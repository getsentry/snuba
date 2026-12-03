"""
Run EAP RPC endpoints against the multi-node cluster, the way Sentry calls them.

This is the EAP counterpart of test_mixed_version_queries.py. In the
clickhouse-mixed-versions CI job the query node and the storage shards run
different ClickHouse versions, as they do in the middle of a rolling upgrade.

Instead of hand-written SQL, these tests go through the RPC endpoints, so the
SQL is what Snuba actually generates for EAP: Map subscripts into the hashed
attributes_* buckets, sample-weighted (extrapolated) aggregates, time-bucketed
series, the co-occurring attributes table, and the GLOBAL IN subqueries that
GetTraces sends to the storage shards (distributed_product_mode = global).
EAP stores attributes in Map columns rather than Nested ones, so INC-2695
itself may not reproduce here. The point is to catch the next cross-version
difference in these shapes before production does.

Each test checks the result, not only that the query ran.
"""

import uuid
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.endpoint_get_trace_pb2 import GetTraceRequest
from sentry_protos.snuba.v1.endpoint_get_traces_pb2 import (
    GetTracesRequest,
    TraceAttribute,
)
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import (
    Expression,
    TimeSeriesRequest,
)
from sentry_protos.snuba.v1.endpoint_trace_item_attributes_pb2 import (
    TraceItemAttributeNamesRequest,
    TraceItemAttributeValuesRequest,
)
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import (
    Column,
    TraceItemColumnValues,
    TraceItemTableRequest,
)
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeAggregation,
    AttributeKey,
    AttributeValue,
    ExtrapolationMode,
    Function,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    ComparisonFilter,
    ExistsFilter,
    TraceItemFilter,
)
from sentry_protos.snuba.v1.trace_item_pb2 import AnyValue

from snuba.clickhouse.pool import ClickhousePool
from snuba.clusters.cluster import ClickhouseClientSettings
from snuba.datasets.storages.factory import get_storage, get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.web.rpc.v1.endpoint_get_trace import EndpointGetTrace
from snuba.web.rpc.v1.endpoint_get_traces import EndpointGetTraces
from snuba.web.rpc.v1.endpoint_time_series import EndpointTimeSeries
from snuba.web.rpc.v1.endpoint_trace_item_attribute_names import (
    EndpointTraceItemAttributeNames,
)
from snuba.web.rpc.v1.endpoint_trace_item_table import EndpointTraceItemTable
from snuba.web.rpc.v1.trace_item_attribute_values import AttributeValuesRequest
from tests.helpers import write_raw_unprocessed_events
from tests.web.rpc.v1.test_utils import gen_item_message

# Separate from the errors test and from anything else in this suite.
ORGANIZATION_ID = 4501
PROJECT_ID = 4501

ITEM_COUNT = 60  # one per minute for an hour
TRACE_COUNT = 12
COLORS = ["red", "green", "blue"]

# Attribute names unique to this file, so the names/values endpoints only see ours.
COLOR = "mixedver.color"
VALUE = "mixedver.value"

# Fixed trace IDs so the cityHash64(trace_id) sharding is deterministic. Item i
# belongs to trace i % TRACE_COUNT, and its color is COLORS[i % 3]. Since
# TRACE_COUNT is a multiple of 3, each trace has a single color, and each trace
# has ITEM_COUNT / TRACE_COUNT items.
TRACE_IDS = [
    uuid.uuid5(uuid.NAMESPACE_URL, f"snuba-eap-mixed-version-test-{t}").hex
    for t in range(TRACE_COUNT)
]
ITEMS_PER_TRACE = ITEM_COUNT // TRACE_COUNT
ITEMS_PER_COLOR = ITEM_COUNT // len(COLORS)

BASE_TIME = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=2)
WINDOW_START = BASE_TIME - timedelta(hours=1)
WINDOW_END = BASE_TIME + timedelta(hours=2)

EAP_ITEMS = StorageKey("eap_items")

COLOR_KEY = AttributeKey(type=AttributeKey.TYPE_STRING, name=COLOR)
VALUE_KEY = AttributeKey(type=AttributeKey.TYPE_DOUBLE, name=VALUE)


def _color(i: int) -> str:
    return COLORS[i % len(COLORS)]


def _values_for(color: str) -> list[float]:
    return [float(i) for i in range(ITEM_COUNT) if _color(i) == color]


def _ts(dt: datetime) -> Timestamp:
    return Timestamp(seconds=int(dt.timestamp()))


def _meta(
    start: datetime = WINDOW_START,
    end: datetime = WINDOW_END,
    trace_item_type: TraceItemType.ValueType = TraceItemType.TRACE_ITEM_TYPE_SPAN,
) -> RequestMeta:
    return RequestMeta(
        project_ids=[PROJECT_ID],
        organization_id=ORGANIZATION_ID,
        cogs_category="test",
        referrer="test.mixed_version",
        start_timestamp=_ts(start),
        end_timestamp=_ts(end),
        trace_item_type=trace_item_type,
        request_id=uuid.uuid4().hex,
    )


def _color_is(color: str) -> TraceItemFilter:
    return TraceItemFilter(
        comparison_filter=ComparisonFilter(
            key=COLOR_KEY, op=ComparisonFilter.OP_EQUALS, value=AttributeValue(val_str=color)
        )
    )


def _py(value: AttributeValue) -> Any:
    kind = value.WhichOneof("value")
    if kind is None or kind in ("is_null", "val_null"):
        return None
    return getattr(value, kind)


def _columns(columns: Sequence[TraceItemColumnValues]) -> dict[str, list[Any]]:
    return {c.attribute_name: [_py(v) for v in c.results] for c in columns}


def _connection() -> ClickhousePool:
    return get_storage(EAP_ITEMS).get_cluster().get_query_connection(ClickhouseClientSettings.QUERY)


@pytest.fixture(scope="module")
def eap_items() -> None:
    messages = [
        gen_item_message(
            start_timestamp=BASE_TIME + timedelta(minutes=i),
            trace_id=TRACE_IDS[i % TRACE_COUNT],
            item_id=uuid.uuid5(
                uuid.NAMESPACE_URL, f"snuba-eap-mixed-version-item-{i}"
            ).int.to_bytes(16, byteorder="little"),
            organization_id=ORGANIZATION_ID,
            project_id=PROJECT_ID,
            attributes={
                COLOR: AnyValue(string_value=_color(i)),
                VALUE: AnyValue(double_value=float(i)),
            },
        )
        for i in range(ITEM_COUNT)
    ]
    write_raw_unprocessed_events(get_writable_storage(EAP_ITEMS), messages)

    conn = _connection()
    # Distributed inserts are asynchronous by default; push them to the shards.
    conn.execute("SYSTEM FLUSH DISTRIBUTED eap_items_1_dist")

    shard_count = int(
        conn.execute(
            "SELECT count(DISTINCT shard_num) FROM system.clusters "
            "WHERE cluster = 'storage_cluster'"
        ).results[0][0]
    )
    shards = conn.execute(
        "SELECT _shard_num, count() FROM eap_items_1_dist "
        f"WHERE organization_id = {ORGANIZATION_ID} GROUP BY _shard_num ORDER BY _shard_num"
    ).results
    assert len(shards) == shard_count, (
        f"expected rows on all {shard_count} storage shards, got {shards}"
    )


def test_trace_item_table_aggregates(eap_items: None) -> None:
    """Group by a string attribute with plain aggregates over a float attribute."""
    response = EndpointTraceItemTable().execute(
        TraceItemTableRequest(
            meta=_meta(),
            filter=TraceItemFilter(exists_filter=ExistsFilter(key=COLOR_KEY)),
            columns=[
                Column(key=COLOR_KEY),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=VALUE_KEY,
                        label="sum",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MIN,
                        key=VALUE_KEY,
                        label="min",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MAX,
                        key=VALUE_KEY,
                        label="max",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[COLOR_KEY],
            order_by=[TraceItemTableRequest.OrderBy(column=Column(key=COLOR_KEY))],
            limit=10,
        )
    )

    colors = sorted(COLORS)
    assert _columns(response.column_values) == {
        COLOR: colors,
        "sum": [sum(_values_for(c)) for c in colors],
        "min": [min(_values_for(c)) for c in colors],
        "max": [max(_values_for(c)) for c in colors],
    }


def test_trace_item_table_extrapolated_count(eap_items: None) -> None:
    """Sample-weighted count, which also computes the reliability expressions."""
    response = EndpointTraceItemTable().execute(
        TraceItemTableRequest(
            meta=_meta(),
            filter=TraceItemFilter(exists_filter=ExistsFilter(key=COLOR_KEY)),
            columns=[
                Column(key=COLOR_KEY),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=VALUE_KEY,
                        label="count",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
                    )
                ),
            ],
            group_by=[COLOR_KEY],
            order_by=[TraceItemTableRequest.OrderBy(column=Column(key=COLOR_KEY))],
            limit=10,
        )
    )

    assert _columns(response.column_values) == {
        COLOR: sorted(COLORS),
        "count": [ITEMS_PER_COLOR] * len(COLORS),
    }


def test_trace_item_table_rows(eap_items: None) -> None:
    """Non-aggregated rows, filtered and ordered on Map subscripts."""
    response = EndpointTraceItemTable().execute(
        TraceItemTableRequest(
            meta=_meta(),
            filter=_color_is("red"),
            columns=[Column(key=COLOR_KEY), Column(key=VALUE_KEY)],
            order_by=[TraceItemTableRequest.OrderBy(column=Column(key=VALUE_KEY))],
            limit=100,
        )
    )

    assert _columns(response.column_values) == {
        COLOR: ["red"] * ITEMS_PER_COLOR,
        VALUE: _values_for("red"),
    }


def test_time_series_grouped(eap_items: None) -> None:
    """Time-bucketed conditional aggregates, grouped by an attribute."""
    granularity_secs = 15 * 60
    response = EndpointTimeSeries().execute(
        TimeSeriesRequest(
            meta=_meta(start=BASE_TIME, end=BASE_TIME + timedelta(hours=1)),
            expressions=[
                Expression(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=VALUE_KEY,
                        label="count",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                    label="count",
                )
            ],
            group_by=[COLOR_KEY],
            granularity_secs=granularity_secs,
        )
    )

    buckets = [_ts(BASE_TIME + timedelta(seconds=s)) for s in range(0, 3600, granularity_secs)]
    per_bucket = granularity_secs // 60 // len(COLORS)
    series = {s.group_by_attributes[COLOR]: s for s in response.result_timeseries}
    assert sorted(series) == sorted(COLORS)
    for color, s in series.items():
        assert list(s.buckets) == buckets, color
        assert [(p.data, p.data_present) for p in s.data_points] == [(per_bucket, True)] * len(
            buckets
        ), color


def test_attribute_names(eap_items: None) -> None:
    """Reads the co-occurring attributes table the storage shards fill."""
    response = EndpointTraceItemAttributeNames().execute(
        TraceItemAttributeNamesRequest(
            meta=_meta(),
            limit=100,
            type=AttributeKey.Type.TYPE_STRING,
            value_substring_match="mixedver",
        )
    )

    assert [a.name for a in response.attributes] == [COLOR]


def test_attribute_values(eap_items: None) -> None:
    response = AttributeValuesRequest().execute(
        TraceItemAttributeValuesRequest(meta=_meta(), key=COLOR_KEY, limit=10)
    )

    assert sorted(response.values) == sorted(COLORS)


def test_get_traces_with_filter(eap_items: None) -> None:
    """GetTraces filters items on the shards and joins back by trace_id (GLOBAL IN)."""
    response = EndpointGetTraces().execute(
        GetTracesRequest(
            meta=_meta(trace_item_type=TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED),
            filters=[
                GetTracesRequest.TraceFilter(
                    item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                    filter=_color_is("red"),
                )
            ],
            attributes=[
                TraceAttribute(key=TraceAttribute.Key.KEY_TRACE_ID),
                TraceAttribute(key=TraceAttribute.Key.KEY_TOTAL_ITEM_COUNT),
                TraceAttribute(key=TraceAttribute.Key.KEY_FILTERED_ITEM_COUNT),
            ],
            limit=100,
        )
    )

    traces = {}
    for trace in response.traces:
        attrs = {a.key: _py(a.value) for a in trace.attributes}
        traces[attrs[TraceAttribute.Key.KEY_TRACE_ID]] = (
            attrs[TraceAttribute.Key.KEY_TOTAL_ITEM_COUNT],
            attrs[TraceAttribute.Key.KEY_FILTERED_ITEM_COUNT],
        )

    red_traces = {
        trace_id: (ITEMS_PER_TRACE, ITEMS_PER_TRACE)
        for t, trace_id in enumerate(TRACE_IDS)
        if _color(t) == "red"
    }
    assert traces == red_traces


def test_get_trace(eap_items: None) -> None:
    """Fetches every item in one trace with its attributes."""
    trace_id = TRACE_IDS[1]
    response = EndpointGetTrace().execute(
        GetTraceRequest(
            meta=_meta(trace_item_type=TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED),
            trace_id=trace_id,
            items=[GetTraceRequest.TraceItem(item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN)],
        )
    )

    found = []
    for group in response.item_groups:
        for item in group.items:
            attrs = {a.key.name: _py(a.value) for a in item.attributes}
            found.append((attrs.get(VALUE), attrs.get(COLOR)))
    expected = sorted((float(i), _color(i)) for i in range(ITEM_COUNT) if i % TRACE_COUNT == 1)
    assert sorted(found) == expected
