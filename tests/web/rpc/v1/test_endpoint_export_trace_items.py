import re
import uuid
from collections import namedtuple
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.endpoint_trace_items_pb2 import ExportTraceItemsRequest
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeKey,
    AttributeValue,
    StrArray,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    ComparisonFilter,
    TraceItemFilter,
)
from sentry_protos.snuba.v1.trace_item_pb2 import AnyValue, TraceItem

from snuba.datasets.storages.factory import get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.web import QueryResult
from snuba.web.query import run_query
from snuba.web.rpc.storage_routing.routing_strategies.outcomes_flex_time import (
    OutcomesFlexTimeRoutingStrategy,
)
from snuba.web.rpc.v1.endpoint_export_trace_items import (
    EndpointExportTraceItems,
    FlexWindow,
    KeysetCursor,
)
from tests.base import BaseApiTest
from tests.configs.component_config import set_component_config
from tests.helpers import write_raw_unprocessed_events
from tests.web.rpc.v1.routing_strategies.common import override_component_config
from tests.web.rpc.v1.test_utils import _DEFAULT_ATTRIBUTES, BASE_TIME, gen_item_message

_SPAN_COUNT = 120
_LOG_COUNT = 10
_REQUEST_ID = uuid.uuid4().hex
_SPANS_TRACE_IDS = [uuid.uuid4().hex for _ in range(_SPAN_COUNT)]
_SPANS_ITEM_IDS = [
    int(uuid.uuid4().hex[:16], 16).to_bytes(16, byteorder="little", signed=False)
    for _ in range(_SPAN_COUNT)
]
_LOGS_TRACE_IDS = [uuid.uuid4().hex for _ in range(_LOG_COUNT)]
_LOGS_ITEM_IDS = [
    int(uuid.uuid4().hex[:16], 16).to_bytes(16, byteorder="little", signed=False)
    for _ in range(_LOG_COUNT)
]

_SPANS = [
    gen_item_message(
        start_timestamp=BASE_TIME + timedelta(seconds=i),
        trace_id=_SPANS_TRACE_IDS[i],
        item_id=_SPANS_ITEM_IDS[i],
        project_id=i % 3 + 1,
    )
    for i in range(_SPAN_COUNT)  # 2 minutes
]
# Sorted ascending as UUIDs (second half first) but descending as hex strings.
_SAME_SECOND_TRACE_IDS = [f"{10 - i:016x}{i:016x}" for i in range(10)]

_LOGS = [
    gen_item_message(
        start_timestamp=BASE_TIME + timedelta(seconds=i),
        trace_id=_LOGS_TRACE_IDS[i],
        type=TraceItemType.TRACE_ITEM_TYPE_LOG,
        item_id=_LOGS_ITEM_IDS[i],
        project_id=i % 3 + 1,
    )
    for i in range(_LOG_COUNT)
]


def _assert_attributes_keys(trace_items: list[TraceItem]) -> None:
    for trace_item in trace_items:
        actual_keys = set(dict(trace_item.attributes).keys())
        expected_keys = set(
            _DEFAULT_ATTRIBUTES.keys()
            | {
                "sentry.end_timestamp_precise",
                "sentry.received",
                "sentry.start_timestamp_precise",
                "start_timestamp_ms",
                "sentry._internal.ingested_at",
                "sentry._internal.received_at",
            }
        )
        # Past the cutoff every array attribute is read from the typed attributes_array_*
        # map columns, so arbitrary array attributes (e.g. "i_am_an_array") are exported
        # too — no longer limited to the attributes_array JSON-column allowlist.
        assert actual_keys == expected_keys


def _assert_order_by(sql: str) -> None:
    assert (
        "ORDER BY organization_id ASC, project_id ASC, item_type ASC, timestamp ASC, trace_id ASC, item_id ASC"
        in sql
    )


@pytest.fixture(autouse=False)
def setup_teardown(eap: None, redis_db: None) -> None:
    items_storage = get_writable_storage(StorageKey("eap_items"))
    write_raw_unprocessed_events(items_storage, _SPANS)
    write_raw_unprocessed_events(items_storage, _LOGS)


@pytest.mark.eap
@pytest.mark.redis_db
class TestExportTraceItems(BaseApiTest):
    def test_timerange_without_data(self, setup_teardown: Any) -> None:
        ts = Timestamp()
        ts.GetCurrentTime()
        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(
                    seconds=int((BASE_TIME - timedelta(seconds=10)).timestamp())
                ),
                end_timestamp=Timestamp(seconds=int((BASE_TIME).timestamp())),
                request_id=_REQUEST_ID,
            ),
        )
        response = EndpointExportTraceItems().execute(message)

        assert response.trace_items == []

    def test_export_single_item(self) -> None:
        item_id = uuid.uuid4().int.to_bytes(16, byteorder="little", signed=False)
        write_raw_unprocessed_events(
            get_writable_storage(StorageKey("eap_items")),
            [gen_item_message(start_timestamp=BASE_TIME, item_id=item_id)],
        )

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=int(BASE_TIME.timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=1)).timestamp())
                ),
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                request_id=_REQUEST_ID,
            ),
        )
        response = EndpointExportTraceItems().execute(message)

        actual = response.trace_items[0].item_id
        assert actual == item_id[::-1]

    def test_with_pagination(self, setup_teardown: Any) -> None:
        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=int((BASE_TIME).timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=_SPAN_COUNT)).timestamp())
                ),
            ),
            limit=20,
        )
        items: list[TraceItem] = []
        for _ in range(1, 100):
            response = EndpointExportTraceItems().execute(message)
            items.extend(response.trace_items)
            if len(response.trace_items) == 20:
                assert not response.page_token.end_pagination
            else:
                assert response.page_token.end_pagination
                break
            message.page_token.CopyFrom(response.page_token)

        _assert_attributes_keys(items)

        assert len(items) == _SPAN_COUNT + _LOG_COUNT

    def test_with_filter(self, setup_teardown: Any) -> None:
        filter_color = "red"
        items = [
            gen_item_message(
                start_timestamp=BASE_TIME,
                attributes={"color": AnyValue(string_value=color)},
            )
            for color in [
                filter_color,
                *[str(s) for s in range(10)],
                filter_color,
                filter_color + "not",
            ]
        ]
        write_raw_unprocessed_events(get_writable_storage(StorageKey("eap_items")), items)

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=int(BASE_TIME.timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=1)).timestamp())
                ),
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                request_id=_REQUEST_ID,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_STRING,
                        name="color",
                    ),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_str=filter_color),
                ),
            ),
        )
        response = EndpointExportTraceItems().execute(message)

        assert len(response.trace_items) == 2
        assert all(i.attributes["color"].string_value == filter_color for i in response.trace_items)

    def test_with_trace_id_filter(self, setup_teardown: Any) -> None:
        """
        Some columns require special handling.  sentry.trace_id is one of them.
        """
        filter_trace_id = uuid.uuid4().hex
        items = [
            gen_item_message(
                start_timestamp=BASE_TIME,
                trace_id=trace_id,
            )
            for trace_id in [
                filter_trace_id,
                *[uuid.uuid4().hex for _ in range(10)],
                filter_trace_id,
            ]
        ]
        write_raw_unprocessed_events(get_writable_storage(StorageKey("eap_items")), items)

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=int(BASE_TIME.timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=1)).timestamp())
                ),
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                request_id=_REQUEST_ID,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_STRING,
                        name="sentry.trace_id",
                    ),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_str=filter_trace_id),
                ),
            ),
        )
        response = EndpointExportTraceItems().execute(message)

        assert len(response.trace_items) == 2
        assert all(i.trace_id == filter_trace_id for i in response.trace_items)

    def test_pagination_with_filter(self, eap: Any, monkeypatch: Any) -> None:
        # Capture the SQL of every page so we can also assert at the SQL level that
        # keyset pagination stays anchored to the same total ordering as the ORDER BY.
        captured: dict[str, Any] = {}

        def _capture(
            dataset: Any,
            request: Any,
            timer: Any,
            robust: bool = False,
            concurrent_queries_gauge: Any | None = None,
        ) -> QueryResult:
            qr = run_query(dataset, request, timer, robust, concurrent_queries_gauge)
            captured["query_result"] = qr
            return qr

        monkeypatch.setattr("snuba.web.rpc.v1.endpoint_export_trace_items.run_query", _capture)

        total = 23
        limit = 5

        item_ids: dict[str, list[bytes]] = {"red": [], "blue": []}
        items: list[bytes] = []
        for i in range(total):
            item_id = uuid.uuid4().int.to_bytes(16, byteorder="little")
            color = list(item_ids.keys())[i % 2]
            # endianness for item_id doesn't get un-reversed on an export like
            # it does for get_trace, reversing it here for easier validation later
            item_ids[color].append(item_id[::-1])
            items.append(
                gen_item_message(
                    start_timestamp=BASE_TIME + timedelta(seconds=i),
                    item_id=item_id,
                    project_id=i % 3 + 1,
                    attributes={"color": AnyValue(string_value=color)},
                )
            )
        write_raw_unprocessed_events(get_writable_storage(StorageKey("eap_items")), items)

        seen_by_query: list[list[bytes]] = []
        for i in range(2):
            message = ExportTraceItemsRequest(
                meta=RequestMeta(
                    project_ids=[1, 2, 3],
                    organization_id=1,
                    cogs_category="something",
                    referrer="something",
                    start_timestamp=Timestamp(seconds=int(BASE_TIME.timestamp())),
                    end_timestamp=Timestamp(
                        seconds=int((BASE_TIME + timedelta(seconds=total)).timestamp())
                    ),
                    trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                ),
                filter=TraceItemFilter(
                    comparison_filter=ComparisonFilter(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color"),
                        op=ComparisonFilter.OP_EQUALS,
                        value=AttributeValue(val_str="red"),
                    ),
                ),
                limit=limit,
            )

            seen: list[bytes] = []
            response = EndpointExportTraceItems().execute(message)  # readibility hack
            while not response.page_token.end_pagination:
                response = EndpointExportTraceItems().execute(message)
                assert all(
                    i.attributes["color"].string_value == "red" for i in response.trace_items
                )
                _assert_order_by(captured["query_result"].extra["sql"])

                seen += [i.item_id for i in response.trace_items]

                message.page_token.CopyFrom(response.page_token)

            assert len(seen) == len(set(seen))
            assert set(seen) == set(item_ids["red"])
            seen_by_query.append(seen)

        assert all(s == seen_by_query[0] for s in seen_by_query)

    def test_pagination_with_128_bit_item_id(self, eap: Any, redis_db: Any) -> None:
        num_items = 120
        trace_id = uuid.uuid4().hex
        items_data = [
            gen_item_message(
                start_timestamp=BASE_TIME,
                trace_id=trace_id,
                item_id=uuid.uuid4().int.to_bytes(16, byteorder="little"),
                project_id=1,
            )
            for _ in range(num_items)
        ]
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(items_storage, items_data)

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=int(BASE_TIME.timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=1)).timestamp())
                ),
            ),
            limit=1,
        )
        items: list[TraceItem] = []
        seen_item_ids: set[bytes] = set()
        for _ in range(1, num_items + 2):
            response = EndpointExportTraceItems().execute(message)
            for item in response.trace_items:
                assert item.item_id not in seen_item_ids, (
                    f"item_id {item.item_id.hex()} returned more than once, "
                    f"pagination is not making progress"
                )
                seen_item_ids.add(item.item_id)
            items.extend(response.trace_items)
            if response.page_token.end_pagination:
                break
            message.page_token.CopyFrom(response.page_token)

        assert len(items) == num_items

    @pytest.mark.parametrize(
        "trace_filter",
        [
            None,
            TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.trace_id"),
                    op=ComparisonFilter.OP_IN,
                    value=AttributeValue(val_str_array=StrArray(values=_SAME_SECOND_TRACE_IDS)),
                ),
            ),
        ],
        ids=["no_filter", "trace_id_filter"],
    )
    def test_pagination_within_one_second_across_traces(
        self, eap: Any, redis_db: Any, trace_filter: TraceItemFilter | None
    ) -> None:
        # Every item shares one second, so pages are split by trace_id and item_id.
        # ClickHouse sorts UUIDs by their second half first, and these trace ids sort
        # in opposite orders as UUIDs and as hex strings. The trace_id filter makes
        # the storage processors keep trace_id and item_id as raw columns in the
        # cursor condition instead of hex strings, so both renderings are covered.
        written_item_ids: list[bytes] = []
        messages: list[bytes] = []
        for trace_id in _SAME_SECOND_TRACE_IDS:
            item_id = uuid.uuid4().int.to_bytes(16, byteorder="little")
            written_item_ids.append(item_id[::-1])
            messages.append(
                gen_item_message(
                    start_timestamp=BASE_TIME,
                    trace_id=trace_id,
                    item_id=item_id,
                    project_id=1,
                )
            )
        write_raw_unprocessed_events(get_writable_storage(StorageKey("eap_items")), messages)

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=int(BASE_TIME.timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=1)).timestamp())
                ),
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=trace_filter,
            limit=3,
        )
        seen: list[bytes] = []
        for _ in range(len(written_item_ids) + 1):
            response = EndpointExportTraceItems().execute(message)
            seen += [i.item_id for i in response.trace_items]
            if response.page_token.end_pagination:
                break
            message.page_token.CopyFrom(response.page_token)

        assert sorted(seen) == sorted(written_item_ids)

    def test_no_transformation_on_order_by(self, setup_teardown: Any, monkeypatch: Any) -> None:
        # Wrap the real run_query to capture the actual QueryResult while still hitting ClickHouse.
        captured: dict[str, Any] = {}

        def wrapper(
            dataset: Any,
            request: Any,
            timer: Any,
            robust: bool = False,
            concurrent_queries_gauge: Any | None = None,
        ) -> QueryResult:
            qr = run_query(dataset, request, timer, robust, concurrent_queries_gauge)
            captured["query_result"] = qr
            return qr

        monkeypatch.setattr("snuba.web.rpc.v1.endpoint_export_trace_items.run_query", wrapper)

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="integration-test",
                start_timestamp=Timestamp(seconds=int((BASE_TIME).timestamp())),
                end_timestamp=Timestamp(
                    seconds=int((BASE_TIME + timedelta(seconds=_SPAN_COUNT)).timestamp())
                ),
                request_id=_REQUEST_ID,
            ),
        )

        EndpointExportTraceItems().execute(message)

        _assert_order_by(captured["query_result"].extra["sql"])

    @pytest.mark.parametrize(
        "trace_filter, expected_colors, routed_count, earlier_count",
        [
            (None, {"red", "blue"}, 15, 5),
            (
                TraceItemFilter(
                    comparison_filter=ComparisonFilter(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color"),
                        op=ComparisonFilter.OP_EQUALS,
                        value=AttributeValue(val_str="red"),
                    ),
                ),
                {"red"},
                7,
                3,
            ),
        ],
    )
    def test_pagination_with_real_flex_window(
        self,
        eap: Any,
        redis_db: Any,
        monkeypatch: Any,
        trace_filter: TraceItemFilter | None,
        expected_colors: set[str],
        routed_count: int,
        earlier_count: int,
    ) -> None:
        """
        Verify end-to-end flex-window pagination by capturing the full sequence of
        queries, with and without a filter applied.

        Setup: 20 items [T0, T0+20s) alternating red/blue, limit=4, routing mock returns
        20 outcomes for any window crossing T0+5s → narrows to [T0+5, T0+20). After that
        window is exhausted a window-only token advances to the earlier slice [T0, T0+5).
        The filter is orthogonal to routing, so it narrows identically either way; only
        the per-window item counts change.
        """
        total = 20
        max_items = 15
        start_sec = int(BASE_TIME.timestamp())
        end_sec = start_sec + total
        # 20 outcomes / max 15 → factor 4/3 → routed window = last 15s = [T0+5, T0+20)
        routed_start_sec = start_sec + 5

        # (item_id, color) for every written item. item_id is reversed because export does
        # not un-reverse endianness; full 128-bit ids make the reversal a real permutation.
        written_items: list[tuple[bytes, str]] = []
        messages = []
        for i in range(total):
            item_id = uuid.uuid4().int.to_bytes(16, byteorder="little")
            color = "red" if i % 2 == 0 else "blue"
            written_items.append((item_id[::-1], color))
            messages.append(
                gen_item_message(
                    start_timestamp=BASE_TIME + timedelta(seconds=i),
                    item_id=item_id,
                    type=TraceItemType.TRACE_ITEM_TYPE_LOG,
                    project_id=1,
                    attributes={"color": AnyValue(string_value=color)},
                )
            )
        write_raw_unprocessed_events(get_writable_storage(StorageKey("eap_items")), messages)

        expected_ids = {item_id for item_id, color in written_items if color in expected_colors}

        set_component_config(OutcomesFlexTimeRoutingStrategy(), "max_items_to_query", max_items)

        # outcomes_hourly buckets by hour, so second-level splits are invisible to routing.
        # Mock the count directly so each sub-range sees the logically correct volume.
        def _mock_outcomes(self: Any, routing_context: Any, time_window: Any) -> int:
            tw_start = time_window.start_timestamp.seconds
            tw_end = time_window.end_timestamp.seconds
            if tw_start < routed_start_sec < tw_end:
                return 20  # crosses the T0+5 boundary: triggers narrowing
            if tw_start >= routed_start_sec:
                return 14  # entirely in [T0+5, T0+20): below max, no narrowing
            return 6  # entirely in [T0, T0+5): below max, no narrowing

        monkeypatch.setattr(
            OutcomesFlexTimeRoutingStrategy,
            "get_ingested_items_for_timerange",
            _mock_outcomes,
        )

        # Capture the actual time window each query ran against by parsing the SQL.
        sql_queried_windows: list[tuple[int, int]] = []

        def _capture_query(
            dataset: Any,
            request: Any,
            timer: Any,
            robust: bool = False,
            concurrent_queries_gauge: Any = None,
        ) -> QueryResult:
            qr = run_query(dataset, request, timer, robust, concurrent_queries_gauge)
            sql = qr.extra.get("sql", "")
            start_m = re.search(r"greaterOrEquals\(timestamp, toDateTime\('([^']+)'\)\)", sql)
            end_m = re.search(r"less\(timestamp, toDateTime\('([^']+)'\)\)", sql)
            if start_m and end_m:

                def _to_sec(s: str) -> int:
                    return int(
                        datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC).timestamp()
                    )

                sql_queried_windows.append((_to_sec(start_m.group(1)), _to_sec(end_m.group(1))))
            return qr

        monkeypatch.setattr(
            "snuba.web.rpc.v1.endpoint_export_trace_items.run_query", _capture_query
        )

        message = ExportTraceItemsRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=Timestamp(seconds=start_sec),
                end_timestamp=Timestamp(seconds=end_sec),
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_LOG,
                downsampled_storage_config=DownsampledStorageConfig(
                    mode=DownsampledStorageConfig.Mode.MODE_HIGHEST_ACCURACY_FLEXTIME
                ),
                request_id=uuid.uuid4().hex,
            ),
            filter=trace_filter,
            limit=4,
        )

        PageRecord = namedtuple(
            "PageRecord",
            ["window_start", "window_end", "items_count", "has_cursor", "end_pagination"],
        )
        records: list[Any] = []
        seen: list[bytes] = []

        with override_component_config(
            OutcomesFlexTimeRoutingStrategy(), "max_items_to_query", max_items
        ):
            while True:
                response = EndpointExportTraceItems().execute(message)
                token = response.page_token
                filter_count = len(token.filter_offset.and_filter.filters)
                assert all(
                    i.attributes["color"].string_value in expected_colors
                    for i in response.trace_items
                ), "a page returned an item outside the filtered set"
                seen += [i.item_id for i in response.trace_items]
                records.append(
                    PageRecord(
                        window_start=sql_queried_windows[-1][0],
                        window_end=sql_queried_windows[-1][1],
                        items_count=len(response.trace_items),
                        has_cursor=filter_count
                        == len(FlexWindow._fields) + len(KeysetCursor._fields),
                        end_pagination=token.end_pagination,
                    )
                )
                if token.end_pagination:
                    break
                message.page_token.CopyFrom(token)

        routed_pages = [r for r in records if r.window_start == routed_start_sec]
        earlier_pages = [r for r in records if r.window_start == start_sec]

        assert len(seen) == len(set(seen)), "an item was returned more than once across pages"
        assert set(seen) == expected_ids, "did not return exactly the expected items"
        assert sum(r.items_count for r in records) == routed_count + earlier_count, (
            "not all items were returned"
        )
        assert records.index(routed_pages[-1]) < records.index(earlier_pages[0]), (
            "routed window [T0+5, T0+20) must be fully exhausted before the earlier slice [T0, T0+5) begins"
        )
        assert sum(r.items_count for r in routed_pages) == routed_count, (
            "routed window [T0+5, T0+20) returned an unexpected number of items"
        )
        assert all(r.has_cursor for r in routed_pages[:-1]), (
            "every full page in the routed window carries a keyset cursor to continue within that window"
        )
        assert not routed_pages[-1].has_cursor, (
            "once the routed window is exhausted the token switches to window-only (no cursor) to advance to the earlier slice"
        )
        assert not routed_pages[-1].end_pagination, (
            "exhausting the routed window is not the end — the earlier slice [T0, T0+5) still needs to be fetched"
        )
        assert sum(r.items_count for r in earlier_pages) == earlier_count, (
            "earlier slice [T0, T0+5) returned an unexpected number of items"
        )
        assert all(r.has_cursor for r in earlier_pages[:-1]), (
            "every full page in the earlier slice carries a keyset cursor"
        )
        assert records[-1].end_pagination, (
            "pagination ends only after the earlier slice is fully consumed"
        )
