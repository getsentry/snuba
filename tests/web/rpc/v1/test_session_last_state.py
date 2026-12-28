import uuid
from datetime import timedelta
from typing import Any

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import Expression, TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import (
    Column,
    TraceItemTableRequest,
)
from sentry_protos.snuba.v1.formula_pb2 import Literal
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeAggregation,
    AttributeKey,
    AttributeValue,
    ExtrapolationMode,
    Function,
    StrArray,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    ComparisonFilter,
    OrFilter,
    TraceItemFilter,
)
from sentry_protos.snuba.v1.trace_item_pb2 import AnyValue, TraceItem

from snuba.datasets.session_last_state import TRACE_ITEM_TYPE_USER_SESSION_STATE
from snuba.datasets.storages.factory import get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.web.rpc.v1.endpoint_time_series import EndpointTimeSeries
from snuba.web.rpc.v1.endpoint_trace_item_table import EndpointTraceItemTable
from tests.base import BaseApiTest
from tests.helpers import write_raw_unprocessed_events
from tests.web.rpc.v1.test_utils import BASE_TIME

S = AttributeKey.Type.TYPE_STRING
SESSION_ID = AttributeKey(name="sentry.session_id", type=S)
USER_ID = AttributeKey(name="user.id", type=S)
STATUS = AttributeKey(name="session.status", type=S)
RELEASE = AttributeKey(name="sentry.release", type=S)
FLAG = AttributeKey(name="flags.new_checkout", type=S)
ERRORS = AttributeKey(name="session.errors", type=AttributeKey.Type.TYPE_DOUBLE)
NONE = ExtrapolationMode.EXTRAPOLATION_MODE_NONE
UNHEALTHY = ["errored", "crashed", "abnormal", "unhandled"]

# (session, user, release, [(status, errors, flag) per update, in order])
SESSIONS: list[tuple[str, str, str, list[tuple[str, int, str | None]]]] = [
    # ends crashed; the flag flipped mid-session: its last value is "on"
    ("s1", "u1", "1.0", [("ok", 0, "off"), ("ok", 0, "off"), ("crashed", 1, "on")]),
    # healthy throughout
    ("s2", "u1", "1.0", [("ok", 0, "off"), ("exited", 0, "off")]),
    # errored, still running
    ("s3", "u2", "1.0", [("ok", 0, "on"), ("errored", 2, "on")]),
    # one update only
    ("s4", "u3", "2.0", [("exited", 0, "on")]),
    # the release changed: counted under 2.0 only
    ("s5", "u4", "1.0", [("ok", 0, "off")]),
]
# s5's second update, written with the release it ended on.
LATE_UPDATE = ("s5", "u4", "2.0", ("abnormal", 0, "off"))


def _session_uuid(name: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, name))


def _update(
    session: str, user: str, release: str, seq: int, status: str, errors: int, flag: str | None
) -> bytes:
    started = BASE_TIME - timedelta(minutes=30)
    ts = Timestamp()
    ts.FromDatetime(started + timedelta(minutes=seq))
    received = Timestamp()
    received.GetCurrentTime()
    attributes = {
        "session.status": AnyValue(string_value=status),
        "session.errors": AnyValue(int_value=errors),
        "session.sequence": AnyValue(int_value=seq),
        "session.started": AnyValue(double_value=started.timestamp()),
        "user.id": AnyValue(string_value=user),
        "sentry.release": AnyValue(string_value=release),
    }
    if flag is not None:
        attributes["flags.new_checkout"] = AnyValue(string_value=flag)
    sid = _session_uuid(session)
    return TraceItem(
        organization_id=1,
        project_id=1,
        item_type=TraceItemType.TRACE_ITEM_TYPE_USER_SESSION,
        timestamp=ts,
        trace_id=uuid.UUID(sid).hex,
        session_id=sid,
        item_id=uuid.uuid4().int.to_bytes(16, byteorder="little"),
        received=received,
        retention_days=90,
        attributes=attributes,
    ).SerializeToString()


@pytest.fixture
def sessions_in_db(eap: None, redis_db: None) -> None:
    storage = get_writable_storage(StorageKey("eap_items"))
    messages = []
    for session, user, release, updates in SESSIONS:
        for seq, (status, errors, flag) in enumerate(updates):
            messages.append(_update(session, user, release, seq, status, errors, flag))
    # Written out of order, in a later batch: the view must still keep the newest.
    session, user, release, (status, errors, flag) = LATE_UPDATE
    write_raw_unprocessed_events(storage, messages)
    write_raw_unprocessed_events(
        storage, [_update(session, user, release, 5, status, errors, flag)]
    )
    # An older update of s1 arriving last must not replace its newest.
    write_raw_unprocessed_events(storage, [_update("s1", "u1", "1.0", 1, "ok", 0, "off")])


def _meta(item_type: TraceItemType.ValueType) -> RequestMeta:
    return RequestMeta(
        project_ids=[1],
        organization_id=1,
        cogs_category="sessions",
        referrer="test.session_last_state",
        start_timestamp=Timestamp(seconds=int((BASE_TIME - timedelta(hours=2)).timestamp())),
        end_timestamp=Timestamp(seconds=int((BASE_TIME + timedelta(hours=1)).timestamp())),
        trace_item_type=item_type,
        request_id=uuid.uuid4().hex,
    )


def _uniq(key: AttributeKey, label: str, filt: TraceItemFilter | None = None) -> Column:
    aggregation = AttributeConditionalAggregation(
        aggregate=Function.FUNCTION_UNIQ,
        key=key,
        label=label,
        extrapolation_mode=NONE,
    )
    if filt is not None:
        aggregation.filter.CopyFrom(filt)
    return Column(label=label, conditional_aggregation=aggregation)


def _unhealthy() -> TraceItemFilter:
    return TraceItemFilter(
        or_filter=OrFilter(
            filters=[
                TraceItemFilter(
                    comparison_filter=ComparisonFilter(
                        key=STATUS,
                        op=ComparisonFilter.OP_IN,
                        value=AttributeValue(val_str_array=StrArray(values=UNHEALTHY)),
                    )
                ),
                TraceItemFilter(
                    comparison_filter=ComparisonFilter(
                        key=ERRORS,
                        op=ComparisonFilter.OP_GREATER_THAN,
                        value=AttributeValue(val_double=0),
                    )
                ),
            ]
        )
    )


def _healthy_rate() -> Column:
    return Column(
        label="healthy_rate",
        formula=Column.BinaryFormula(
            left=Column(literal=Literal(val_double=1.0)),
            op=Column.BinaryFormula.OP_SUBTRACT,
            right=Column(
                formula=Column.BinaryFormula(
                    left=_uniq(SESSION_ID, "bad", _unhealthy()),
                    op=Column.BinaryFormula.OP_DIVIDE,
                    right=_uniq(SESSION_ID, "all"),
                )
            ),
        ),
    )


def _rows(response: Any) -> list[dict[str, Any]]:
    columns = response.column_values
    out = []
    for i in range(len(columns[0].results) if columns else 0):
        row = {}
        for c in columns:
            v = c.results[i]
            kind = v.WhichOneof("value")
            row[c.attribute_name] = None if v.is_null or kind is None else getattr(v, kind)
        out.append(row)
    return out


@pytest.mark.eap
@pytest.mark.redis_db
class TestSessionLastState(BaseApiTest):
    def test_one_row_per_session_with_its_newest_update(self, sessions_in_db: None) -> None:
        response = EndpointTraceItemTable().execute(
            TraceItemTableRequest(
                meta=_meta(TRACE_ITEM_TYPE_USER_SESSION_STATE),
                columns=[
                    Column(key=SESSION_ID, label="session"),
                    Column(key=STATUS, label="status"),
                    Column(key=RELEASE, label="release"),
                    Column(key=FLAG, label="flag"),
                ],
                order_by=[
                    TraceItemTableRequest.OrderBy(column=Column(key=SESSION_ID, label="session"))
                ],
                limit=100,
            )
        )
        rows = {row["session"]: row for row in _rows(response)}
        expected = {
            "s1": ("crashed", "1.0", "on"),
            "s2": ("exited", "1.0", "off"),
            "s3": ("errored", "1.0", "on"),
            "s4": ("exited", "2.0", "on"),
            "s5": ("abnormal", "2.0", "off"),
        }
        assert len(rows) == len(expected)
        for name, (status, release, flag) in expected.items():
            row = rows[uuid.UUID(_session_uuid(name)).hex]
            assert (row["status"], row["release"], row["flag"]) == (status, release, flag), name

    def test_grouped_by_an_attribute_counts_each_session_once(self, sessions_in_db: None) -> None:
        response = EndpointTraceItemTable().execute(
            TraceItemTableRequest(
                meta=_meta(TRACE_ITEM_TYPE_USER_SESSION_STATE),
                columns=[
                    Column(key=FLAG, label="flag"),
                    _uniq(SESSION_ID, "sessions"),
                    _uniq(USER_ID, "users"),
                    _healthy_rate(),
                ],
                group_by=[FLAG],
                order_by=[TraceItemTableRequest.OrderBy(column=Column(key=FLAG, label="flag"))],
                limit=100,
            )
        )
        by_flag = {row["flag"]: row for row in _rows(response)}
        # off: s2 (healthy), s5 (abnormal); on: s1 (crashed), s3 (errored), s4 (healthy)
        assert by_flag["off"]["sessions"] == 2
        assert by_flag["on"]["sessions"] == 3
        assert by_flag["off"]["users"] == 2
        assert by_flag["on"]["users"] == 3
        assert by_flag["off"]["healthy_rate"] == pytest.approx(0.5)
        assert by_flag["on"]["healthy_rate"] == pytest.approx(1 / 3)
        # Grouping the raw updates instead counts s1 and s3 under both values.
        raw = EndpointTraceItemTable().execute(
            TraceItemTableRequest(
                meta=_meta(TraceItemType.TRACE_ITEM_TYPE_USER_SESSION),
                columns=[Column(key=FLAG, label="flag"), _uniq(SESSION_ID, "sessions")],
                group_by=[FLAG],
                order_by=[TraceItemTableRequest.OrderBy(column=Column(key=FLAG, label="flag"))],
                limit=100,
            )
        )
        assert sum(row["sessions"] for row in _rows(raw)) == 6

    def test_time_series_grouped_for_top_events(self, sessions_in_db: None) -> None:
        response = EndpointTimeSeries().execute(
            TimeSeriesRequest(
                meta=_meta(TRACE_ITEM_TYPE_USER_SESSION_STATE),
                filter=TraceItemFilter(
                    comparison_filter=ComparisonFilter(
                        key=RELEASE,
                        op=ComparisonFilter.OP_IN,
                        value=AttributeValue(val_str_array=StrArray(values=["1.0", "2.0"])),
                    )
                ),
                group_by=[RELEASE],
                granularity_secs=3600,
                expressions=[
                    Expression(
                        label="sessions",
                        aggregation=AttributeAggregation(
                            aggregate=Function.FUNCTION_UNIQ,
                            key=SESSION_ID,
                            label="sessions",
                            extrapolation_mode=NONE,
                        ),
                    )
                ],
            )
        )
        totals = {
            ts.group_by_attributes["sentry.release"]: sum(
                dp.data for dp in ts.data_points if dp.data_present
            )
            for ts in response.result_timeseries
        }
        assert totals == {"1.0": 3, "2.0": 2}
