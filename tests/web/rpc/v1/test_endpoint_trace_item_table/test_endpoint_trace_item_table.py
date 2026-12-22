import re
from dataclasses import replace
from datetime import datetime, timedelta
from math import isclose
from typing import Any
from unittest.mock import MagicMock, call, patch

import pytest
import time_machine
from google.protobuf.json_format import MessageToDict, ParseDict
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.downsampled_storage_pb2 import (
    DownsampledStorageConfig,
    DownsampledStorageMeta,
)
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import (
    AggregationAndFilter,
    AggregationComparisonFilter,
    AggregationFilter,
    AggregationOrFilter,
    Column,
    TraceItemColumnValues,
    TraceItemTableRequest,
    TraceItemTableResponse,
)
from sentry_protos.snuba.v1.error_pb2 import Error as ErrorProto
from sentry_protos.snuba.v1.formula_pb2 import Literal
from sentry_protos.snuba.v1.request_common_pb2 import (
    PageToken,
    QueryInfo,
    QueryMetadata,
    QueryStats,
    RequestMeta,
    ResponseMeta,
    TraceItemType,
)
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    Array,
    AttributeAggregation,
    AttributeKey,
    AttributeKeyExpression,
    AttributeValue,
    ExtrapolationMode,
    Function,
    RankedBy,
    Reliability,
    VirtualColumnContext,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    ComparisonFilter,
    ExistsFilter,
    NotFilter,
    OrFilter,
    TraceItemFilter,
)
from sentry_protos.snuba.v1.trace_item_pb2 import AnyValue, ArrayValue

from snuba.clickhouse.errors import ClickhouseError
from snuba.datasets.storages.factory import get_storage, get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.downsampled_storage_tiers import Tier
from snuba.protos.common import ATTRIBUTES_TO_COALESCE, _resolve_canonical
from snuba.query import LimitBy, OrderBy, OrderByDirection
from snuba.query.dsl import Functions as f
from snuba.query.dsl import column as snuba_column
from snuba.query.expressions import Expression
from snuba.web import QueryException
from snuba.web.rpc import RPCEndpoint
from snuba.web.rpc.common.aggregation import aggregation_to_expression
from snuba.web.rpc.common.common import attribute_key_to_expression, attribute_key_to_expression_for
from snuba.web.rpc.common.exceptions import (
    BadSnubaRPCRequestException,
    QueryTimeoutException,
)
from snuba.web.rpc.common.trace_item_table import convert_results
from snuba.web.rpc.proto_visitor import (
    AggregationToConditionalAggregationVisitor,
    TraceItemTableRequestWrapper,
)
from snuba.web.rpc.storage_routing.common import encode_routing_hint
from snuba.web.rpc.v1.endpoint_trace_item_table import (
    EndpointTraceItemTable,
    _apply_labels_to_columns,
    _validate_limit_by,
    _validate_order_by,
    _validate_select_and_groupby,
    build_query,
)
from tests.base import BaseApiTest
from tests.helpers import write_raw_unprocessed_events
from tests.web.rpc.v1.test_utils import (
    BASE_TIME,
    END_TIMESTAMP,
    RELEASE_TAG,
    SERVER_NAME,
    START_TIMESTAMP,
    gen_item_message,
    write_eap_item,
)

_SPAN_COUNT = 120


@pytest.fixture(autouse=False)
def setup_teardown(clickhouse_db: None, redis_db: None) -> None:
    items_storage = get_writable_storage(StorageKey("eap_items"))
    messages = [
        gen_item_message(
            start_timestamp=BASE_TIME + timedelta(minutes=i),
            item_id=int("123456781234567d", 16).to_bytes(16, byteorder="little"),
            attributes={
                "color": AnyValue(string_value=["red", "green", "blue"][i % 3]),
                "eap.measurement": AnyValue(int_value=[1, 200, 3000][i % 3]),
                "location": AnyValue(string_value=["mobile", "frontend", "backend"][i % 3]),
                "custom_measurement": AnyValue(double_value=420.0),
                "custom_tag": AnyValue(string_value="blah"),
                "variable_tag": AnyValue(string_value=f"tag{i}"),
            },
        )
        for i in range(_SPAN_COUNT)
    ]
    write_raw_unprocessed_events(items_storage, messages)


@pytest.mark.clickhouse_db
@pytest.mark.redis_db
class TestTraceItemTable(BaseApiTest):
    def test_basic(self) -> None:
        ts = Timestamp()
        ts.GetCurrentTime()
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=ts,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                )
            ],
            limit=10,
        )
        response = self.app.post("/rpc/EndpointTraceItemTable/v1", data=message.SerializeToString())
        error_proto = ErrorProto()
        if response.status_code != 200:
            error_proto.ParseFromString(response.data)
        assert response.status_code == 200, error_proto

    def test_OOM(self, monkeypatch: Any) -> None:
        ts = Timestamp()
        ts.GetCurrentTime()
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=ts,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                )
            ],
            limit=10,
        )
        metrics_mock = MagicMock()
        monkeypatch.setattr(RPCEndpoint, "metrics", property(lambda x: metrics_mock))
        with (
            patch(
                "snuba.clickhouse.connect.ClickhouseConnectPool.execute",
                side_effect=ClickhouseError(
                    "DB::Exception: Received from snuba-events-analytics-platform-1-1:1111. DB::Exception: Memory limit (for query) exceeded: would use 1.11GiB (attempt to allocate chunk of 111111 bytes), maximum: 1.11 GiB. Blahblahblahblahblahblahblah",
                    code=241,
                ),
            ),
            patch("snuba.web.rpc.sentry_sdk.capture_exception") as sentry_sdk_mock,
        ):
            with pytest.raises(QueryException) as e:
                EndpointTraceItemTable().execute(message)
            assert "DB::Exception: Memory limit (for query) exceeded" in str(e.value)

            sentry_sdk_mock.assert_called()
            assert metrics_mock.increment.call_args_list.count(call("OOM_query")) == 1

    def test_timeout(self, monkeypatch: Any) -> None:
        ts = Timestamp()
        ts.GetCurrentTime()
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=ts,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                downsampled_storage_config=DownsampledStorageConfig(
                    mode=DownsampledStorageConfig.MODE_NORMAL
                ),
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                )
            ],
            limit=10,
        )
        metrics_mock = MagicMock()
        monkeypatch.setattr(RPCEndpoint, "metrics", property(lambda x: metrics_mock))
        with (
            patch(
                "snuba.clickhouse.connect.ClickhouseConnectPool.execute",
                side_effect=ClickhouseError(
                    "DB::Exception: Timeout exceeded: elapsed 32.8457984 seconds, maximum: 30: Blahblahblahblahblahblahblah",
                    code=159,
                ),
            ),
        ):
            with pytest.raises(QueryTimeoutException) as e:
                EndpointTraceItemTable().execute(message)
            assert "Query timed out" in str(e.value)

            metrics_mock.increment.assert_any_call(
                "timeout_query",
                1,
                {
                    "endpoint": "EndpointTraceItemTable",
                    "storage_routing_mode": "MODE_NORMAL",
                    "referrer": "something",
                },
            )

    def test_errors_without_type(self) -> None:
        ts = Timestamp()
        ts.GetCurrentTime()
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=ts,
                end_timestamp=END_TIMESTAMP,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                )
            ],
            limit=10,
        )
        response = self.app.post("/rpc/EndpointTraceItemTable/v1", data=message.SerializeToString())
        error_proto = ErrorProto()
        if response.status_code != 200:
            error_proto.ParseFromString(response.data)
        assert response.status_code == 400, error_proto

    def test_invalid_orderby_label(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="server_name"))],
            order_by=[TraceItemTableRequest.OrderBy(column=Column(label="some_label"))],
        )
        with pytest.raises(BadSnubaRPCRequestException) as excinfo:
            EndpointTraceItemTable().execute(message)
        assert (
            str(excinfo.value) == "Ordered by columns ['some_label'] not selected: ['server_name']"
        )

    def test_with_orderby_label(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="server_name"))],
            order_by=[TraceItemTableRequest.OrderBy(column=Column(label="server_name"))],
        )
        with time_machine.travel(BASE_TIME, tick=False):
            response = EndpointTraceItemTable().execute(message)
            expected_routing_hint = encode_routing_hint(Tier.TIER_1)
        expected_response = TraceItemTableResponse(
            column_values=[
                TraceItemColumnValues(
                    attribute_name="server_name",
                    results=[AttributeValue(val_str=SERVER_NAME) for _ in range(_SPAN_COUNT)],
                )
            ],
            page_token=PageToken(offset=_SPAN_COUNT),
            meta=ResponseMeta(
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                downsampled_storage_meta=DownsampledStorageMeta(
                    can_go_to_higher_accuracy_tier=False,
                ),
                query_info=[
                    QueryInfo(
                        stats=QueryStats(
                            progress_bytes=response.meta.query_info[0].stats.progress_bytes
                        ),
                        metadata=QueryMetadata(),
                        trace_logs="",
                    )
                ],
            ),
            routing_hint=expected_routing_hint,
        )
        assert MessageToDict(response) == MessageToDict(expected_response)

    def test_with_data(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")
                )
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="server_name"))],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="server_name")
                    )
                )
            ],
        )
        with time_machine.travel(BASE_TIME, tick=False):
            response = EndpointTraceItemTable().execute(message)
            expected_routing_hint = encode_routing_hint(Tier.TIER_1)
        expected_response = TraceItemTableResponse(
            column_values=[
                TraceItemColumnValues(
                    attribute_name="server_name",
                    results=[AttributeValue(val_str=SERVER_NAME) for _ in range(_SPAN_COUNT)],
                )
            ],
            page_token=PageToken(offset=_SPAN_COUNT),
            meta=ResponseMeta(
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                downsampled_storage_meta=DownsampledStorageMeta(
                    can_go_to_higher_accuracy_tier=False,
                ),
                query_info=[
                    QueryInfo(
                        stats=QueryStats(
                            progress_bytes=response.meta.query_info[0].stats.progress_bytes
                        ),
                        metadata=QueryMetadata(),
                        trace_logs="",
                    )
                ],
            ),
            routing_hint=expected_routing_hint,
        )
        assert MessageToDict(response) == MessageToDict(expected_response)

    def test_booleans_and_number_compares(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                or_filter=OrFilter(
                    filters=[
                        TraceItemFilter(
                            comparison_filter=ComparisonFilter(
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="eap.measurement",
                                ),
                                op=ComparisonFilter.OP_LESS_THAN_OR_EQUALS,
                                value=AttributeValue(val_double=101),
                            ),
                        ),
                        TraceItemFilter(
                            comparison_filter=ComparisonFilter(
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="eap.measurement",
                                ),
                                op=ComparisonFilter.OP_GREATER_THAN,
                                value=AttributeValue(val_double=999),
                            ),
                        ),
                    ]
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_BOOLEAN, name="sentry.is_segment")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")
                    )
                )
            ],
            limit=61,
        )
        with time_machine.travel(BASE_TIME, tick=False):
            response = EndpointTraceItemTable().execute(message)
            expected_routing_hint = encode_routing_hint(Tier.TIER_1)
        expected_response = TraceItemTableResponse(
            column_values=[
                TraceItemColumnValues(
                    attribute_name="sentry.is_segment",
                    results=[AttributeValue(val_bool=True) for _ in range(61)],
                ),
                TraceItemColumnValues(
                    attribute_name="sentry.item_id",
                    results=[AttributeValue(val_str="123456781234567d") for _ in range(61)],
                ),
            ],
            page_token=PageToken(offset=61),
            meta=ResponseMeta(
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                downsampled_storage_meta=DownsampledStorageMeta(
                    can_go_to_higher_accuracy_tier=False,
                ),
                query_info=[
                    QueryInfo(
                        stats=QueryStats(
                            progress_bytes=response.meta.query_info[0].stats.progress_bytes
                        ),
                        metadata=QueryMetadata(),
                        trace_logs="",
                    )
                ],
            ),
            routing_hint=expected_routing_hint,
        )
        assert response == expected_response

    def test_with_virtual_columns(self, setup_teardown: Any) -> None:
        limit = 5
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=(
                [
                    Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.project_name")
                    ),
                    Column(
                        key=AttributeKey(
                            type=AttributeKey.TYPE_STRING, name="sentry.release_version"
                        )
                    ),
                    Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.sdk.name")),
                ]
            ),
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.project_name")
                    ),
                )
            ],
            limit=limit,
            virtual_column_contexts=[
                VirtualColumnContext(
                    from_column_name="sentry.project_id",
                    to_column_name="sentry.project_name",
                    value_map={"1": "sentry", "2": "snuba"},
                ),
                VirtualColumnContext(
                    from_column_name="sentry.release",
                    to_column_name="sentry.release_version",
                    value_map={RELEASE_TAG: "4.2.0.69"},
                ),
            ],
        )
        with time_machine.travel(BASE_TIME, tick=False):
            response = EndpointTraceItemTable().execute(message)
            expected_routing_hint = encode_routing_hint(Tier.TIER_1)
        expected_response = TraceItemTableResponse(
            column_values=[
                TraceItemColumnValues(
                    attribute_name="sentry.project_name",
                    results=[AttributeValue(val_str="sentry") for _ in range(limit)],
                ),
                TraceItemColumnValues(
                    attribute_name="sentry.release_version",
                    results=[AttributeValue(val_str="4.2.0.69") for _ in range(limit)],
                ),
                TraceItemColumnValues(
                    attribute_name="sentry.sdk.name",
                    results=[AttributeValue(val_str="sentry.python.django") for _ in range(limit)],
                ),
            ],
            page_token=PageToken(offset=limit),
            meta=ResponseMeta(
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                downsampled_storage_meta=DownsampledStorageMeta(
                    can_go_to_higher_accuracy_tier=False,
                ),
                query_info=[
                    QueryInfo(
                        stats=QueryStats(
                            progress_bytes=response.meta.query_info[0].stats.progress_bytes
                        ),
                        metadata=QueryMetadata(),
                        trace_logs="",
                    )
                ],
            ),
            routing_hint=expected_routing_hint,
        )
        assert response.page_token == expected_response.page_token
        # make sure columns are ordered in the order they are requested
        assert [c.attribute_name for c in response.column_values] == [
            "sentry.project_name",
            "sentry.release_version",
            "sentry.sdk.name",
        ]
        assert response == expected_response, (
            MessageToDict(response),
            MessageToDict(expected_response),
        )

    def test_order_by_virtual_columns(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="special_color")),
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="special_color")
                    )
                )
            ],
            limit=61,
            virtual_column_contexts=[
                VirtualColumnContext(
                    from_column_name="color",
                    to_column_name="special_color",
                    value_map={"red": "1", "green": "2", "blue": "3"},
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        result_colors = [c.val_str for c in response.column_values[0].results]
        assert sorted(result_colors) == result_colors

    def test_table_with_aggregates_backward_compat(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MAX,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="max(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="avg(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="location",
                results=[
                    AttributeValue(val_str="backend"),
                    AttributeValue(val_str="frontend"),
                    AttributeValue(val_str="mobile"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="max(my.float.field)",
                results=[
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="avg(my.float.field)",
                results=[
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                ],
            ),
        ]

    def test_table_with_aggregates(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MAX,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="max(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="avg(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)

        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="location",
                results=[
                    AttributeValue(val_str="backend"),
                    AttributeValue(val_str="frontend"),
                    AttributeValue(val_str="mobile"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="max(my.float.field)",
                results=[
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="avg(my.float.field)",
                results=[
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                    AttributeValue(val_double=101.2),
                ],
            ),
        ]

    def test_any_aggregation_with_string_attribute(self, setup_teardown: Any) -> None:
        """Test that any() aggregation works with string attributes.

        The fixture creates 120 spans all with custom_tag="blah".
        Using any() on this attribute should return "blah" for each group.
        """
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="custom_tag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_ANY,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="custom_tag"),
                        label="any(custom_tag)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)

        # All spans have custom_tag="blah", so any() should return "blah" for each location group
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="location",
                results=[
                    AttributeValue(val_str="backend"),
                    AttributeValue(val_str="frontend"),
                    AttributeValue(val_str="mobile"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="any(custom_tag)",
                results=[
                    AttributeValue(val_str="blah"),
                    AttributeValue(val_str="blah"),
                    AttributeValue(val_str="blah"),
                ],
            ),
        ]

    @pytest.mark.parametrize(
        "aggregate,expected_tags,label",
        [
            (Function.FUNCTION_FIRST, ["tag2", "tag1", "tag0"], "first(variable_tag)"),
            (Function.FUNCTION_LAST, ["tag119", "tag118", "tag117"], "last(variable_tag)"),
        ],
    )
    def test_ordered_aggregation(
        self,
        setup_teardown: Any,
        aggregate: Function.ValueType,
        expected_tags: list[str],
        label: str,
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="variable_tag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="variable_tag"),
                        label=label,
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                            ),
                        ),
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)

        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="location",
                results=[
                    AttributeValue(val_str="backend"),
                    AttributeValue(val_str="frontend"),
                    AttributeValue(val_str="mobile"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name=label,
                results=[AttributeValue(val_str=tag) for tag in expected_tags],
            ),
        ]

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    @pytest.mark.parametrize(
        "aggregate,sort,expected_release",
        [
            (Function.FUNCTION_FIRST, RankedBy.SORT_SEMVER, "1.2.2"),
            (Function.FUNCTION_LAST, RankedBy.SORT_SEMVER, "1.2.10"),
            (Function.FUNCTION_FIRST, RankedBy.SORT_DEFAULT, "1.2.10"),
            (Function.FUNCTION_LAST, RankedBy.SORT_DEFAULT, "1.2.9"),
        ],
    )
    def test_ordered_by_semver_string(
        self,
        aggregate: Function.ValueType,
        sort: "RankedBy.Sort.ValueType",
        expected_release: str,
    ) -> None:
        for i, release in enumerate(["1.2.9", "1.2.10", "1.2.2"]):
            write_eap_item(
                start_timestamp=BASE_TIME + timedelta(minutes=i),
                raw_attributes={
                    "sentry.release": release,
                    "first_semver_marker": "1",
                    "rank_num": float(i),
                },
            )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="first_semver_marker")
                )
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.release"),
                        label="ordered(release)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.release"),
                            sort=sort,
                        ),
                    ),
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        actual_release = response.column_values[0].results[0].val_str
        assert actual_release == expected_release

    # FUNCTION_FIRST / FUNCTION_LAST skip rows missing the ranked_by attribute. The If
    # condition requires ranked_by existence in addition to the return field, so the
    # NULL-ranked row ("no_rank") is excluded. FIRST picks the smallest remaining rank
    # (rank_attr=10), LAST the largest (rank_attr=20).
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    @pytest.mark.parametrize(
        "aggregate,expected_marker",
        [
            (Function.FUNCTION_FIRST, "rank_10"),
            (Function.FUNCTION_LAST, "rank_20"),
        ],
    )
    def test_ordered_skips_null_ranked_by(
        self, aggregate: Function.ValueType, expected_marker: str
    ) -> None:
        rows = [
            # (offset_minutes, rank_attr or None, marker_value)
            (0, None, "no_rank"),
            (1, 20.0, "rank_20"),
            (2, 10.0, "rank_10"),
        ]
        for offset, rank_attr, marker in rows:
            raw_attributes: dict[str, str | float | int | bool] = {
                "first_null_marker": "1",
                "marker_value": marker,
            }
            if rank_attr is not None:
                raw_attributes["rank_attr"] = rank_attr
            write_eap_item(
                start_timestamp=BASE_TIME + timedelta(minutes=offset),
                raw_attributes=raw_attributes,
            )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="first_null_marker")
                )
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="marker_value"),
                        label="ordered(marker_value)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="rank_attr"),
                        ),
                    ),
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].results[0].val_str == expected_marker

    # When multiple rows share the same ranked_by value, sort key is
    # tuple(ranked_by, sentry.timestamp, sentry.item_id), so timestamp breaks the tie:
    # FIRST/argMin -> earliest ts, LAST/argMax -> latest ts.
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    @pytest.mark.parametrize(
        "aggregate,expected_marker",
        [
            (Function.FUNCTION_FIRST, "earliest"),
            (Function.FUNCTION_LAST, "latest"),
        ],
    )
    def test_ordered_tied_ranked_by_breaks_on_timestamp(
        self, aggregate: Function.ValueType, expected_marker: str
    ) -> None:
        rows = [
            # (offset_minutes, marker_value) — same rank_attr on every row
            (0, "earliest"),
            (1, "middle"),
            (2, "latest"),
        ]
        for offset, marker in rows:
            write_eap_item(
                start_timestamp=BASE_TIME + timedelta(minutes=offset),
                raw_attributes={
                    "tied_rank_marker": "1",
                    "marker_value": marker,
                    "rank_attr": 5.0,
                },
            )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="tied_rank_marker")
                )
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="marker_value"),
                        label="ordered(marker_value)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="rank_attr"),
                        ),
                    ),
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].results[0].val_str == expected_marker

    # When ranked_by and timestamp both tie, sort key falls through to sentry.item_id.
    # Smaller item_id wins for FIRST; larger for LAST.
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    @pytest.mark.parametrize(
        "aggregate,expected_marker",
        [
            (Function.FUNCTION_FIRST, "small_id"),
            (Function.FUNCTION_LAST, "large_id"),
        ],
    )
    def test_ordered_tied_ranked_by_and_timestamp_breaks_on_item_id(
        self, aggregate: Function.ValueType, expected_marker: str
    ) -> None:
        same_ts = BASE_TIME + timedelta(minutes=1)
        for item_id, marker in [
            (b"\x00" * 15 + b"\x03", "large_id"),
            (b"\x00" * 15 + b"\x02", "middle_id"),
            (b"\x00" * 15 + b"\x01", "small_id"),
        ]:
            write_eap_item(
                start_timestamp=same_ts,
                item_id=item_id,
                raw_attributes={
                    "tied_item_id_marker": "1",
                    "marker_value": marker,
                    "rank_attr": 5.0,
                },
            )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="tied_item_id_marker")
                )
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="marker_value"),
                        label="ordered(marker_value)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="rank_attr"),
                        ),
                    ),
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].results[0].val_str == expected_marker

    # FUNCTION_FIRST when no row satisfies the aggregate's condition — "first of nothing".
    # Every row has the marker (so the query matches rows) but none has the return attribute,
    # so the aggregate's field-existence condition holds for zero rows. argMinIfOrNull then
    # returns NULL and convert_results surfaces it as is_null=True. There is no string entry
    # in the DefaultValue oneof, so a caller can't substitute a fallback — NULL is the defined
    # result for a string FIRST over an empty set.
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_first_of_nothing_is_null(self) -> None:
        for offset in range(3):
            write_eap_item(
                start_timestamp=BASE_TIME + timedelta(minutes=offset),
                raw_attributes={"first_empty_marker": "1"},
            )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="first_empty_marker")
                )
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_FIRST,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="return_attr"),
                        label="first(return_attr)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                            ),
                        ),
                    ),
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)

        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="first(return_attr)",
                # no qualifying row -> NULL (no string default exists to substitute)
                results=[AttributeValue(is_null=True)],
            ),
        ]

    # FIRST/LAST with a per-aggregate exists filter: only rows that have filter_attr
    # participate. Without the filter, FIRST would pick "a" (earliest) and LAST "d"
    # (latest); with it, those rows are excluded and we get "b" / "c".
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    @pytest.mark.parametrize(
        "aggregate,expected_marker",
        [
            (Function.FUNCTION_FIRST, "b"),
            (Function.FUNCTION_LAST, "c"),
        ],
    )
    def test_ordered_aggregation_with_exists_filter(
        self, aggregate: Function.ValueType, expected_marker: str
    ) -> None:
        rows: list[tuple[int, str, bool]] = [
            # (offset_minutes, marker_value, has_filter_attr)
            (0, "a", False),
            (1, "b", True),
            (2, "c", True),
            (3, "d", False),
        ]
        for offset, marker, has_filter_attr in rows:
            raw_attributes: dict[str, str | float | int | bool] = {
                "ordered_exists_marker": "1",
                "marker_value": marker,
            }
            if has_filter_attr:
                raw_attributes["filter_attr"] = "present"
            write_eap_item(
                start_timestamp=BASE_TIME + timedelta(minutes=offset),
                raw_attributes=raw_attributes,
            )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="ordered_exists_marker")
                )
            ),
            columns=[
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="marker_value"),
                        label="ordered(marker_value)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        ranked_by=RankedBy(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                            ),
                        ),
                        filter=TraceItemFilter(
                            exists_filter=ExistsFilter(
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="filter_attr")
                            )
                        ),
                    ),
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].results[0].val_str == expected_marker

    @pytest.mark.parametrize("location", ["select", "having"])
    def test_ordered_aggregation_requires_ranked_by(
        self, setup_teardown: Any, location: str
    ) -> None:
        first_without_ranked_by = AttributeAggregation(
            aggregate=Function.FUNCTION_FIRST,
            key=AttributeKey(type=AttributeKey.TYPE_STRING, name="variable_tag"),
            label="first(variable_tag)",
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"),
                        label="count()",
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
        )
        if location == "select":
            message.columns.append(Column(aggregation=first_without_ranked_by))
        else:
            message.aggregation_filter.CopyFrom(
                AggregationFilter(
                    comparison_filter=AggregationComparisonFilter(
                        aggregation=first_without_ranked_by,
                        op=AggregationComparisonFilter.OP_EQUALS,
                        val=1,
                    )
                )
            )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="FUNCTION_FIRST and FUNCTION_LAST require ranked_by",
        ):
            EndpointTraceItemTable().execute(message)

    def test_ranked_by_rejected_on_non_ordered_aggregation(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"),
                        label="sum(eap.measurement)",
                        ranked_by=RankedBy(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                            ),
                        ),
                    ),
                ),
            ],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="ranked_by is only supported for FUNCTION_FIRST and FUNCTION_LAST",
        ):
            EndpointTraceItemTable().execute(message)

    @pytest.mark.parametrize("location", ["select", "having"])
    def test_ordered_aggregation_rejects_default_value(
        self, setup_teardown: Any, location: str
    ) -> None:
        first_with_default = AttributeAggregation(
            aggregate=Function.FUNCTION_FIRST,
            key=AttributeKey(type=AttributeKey.TYPE_STRING, name="variable_tag"),
            label="first(variable_tag)",
            ranked_by=RankedBy(
                key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"),
            ),
            default_value_int64=0,
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"),
                        label="count()",
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
        )
        if location == "select":
            message.columns.append(Column(aggregation=first_with_default))
        else:
            message.aggregation_filter.CopyFrom(
                AggregationFilter(
                    comparison_filter=AggregationComparisonFilter(
                        aggregation=first_with_default,
                        op=AggregationComparisonFilter.OP_EQUALS,
                        val=1,
                    )
                )
            )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="FUNCTION_FIRST and FUNCTION_LAST do not support default_value",
        ):
            EndpointTraceItemTable().execute(message)

    def test_nested_ordered_aggregation_requires_ranked_by(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_ADD,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_FIRST,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"
                                ),
                                label="first(eap.measurement)",
                            ),
                        ),
                        right=Column(literal=Literal(val_double=1.0)),
                    ),
                    label="first + 1",
                ),
            ],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="FUNCTION_FIRST and FUNCTION_LAST require ranked_by",
        ):
            EndpointTraceItemTable().execute(message)

    def test_nested_ranked_by_rejected_on_non_ordered_aggregation(
        self, setup_teardown: Any
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_ADD,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_SUM,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"
                                ),
                                label="sum(eap.measurement)",
                                ranked_by=RankedBy(
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                                    ),
                                ),
                            ),
                        ),
                        right=Column(literal=Literal(val_double=1.0)),
                    ),
                    label="sum + 1",
                ),
            ],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="ranked_by is only supported for FUNCTION_FIRST and FUNCTION_LAST",
        ):
            EndpointTraceItemTable().execute(message)

    def test_nested_ordered_aggregation_rejects_default_value(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_ADD,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_FIRST,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"
                                ),
                                label="first(eap.measurement)",
                                ranked_by=RankedBy(
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                                    ),
                                ),
                                default_value_int64=0,
                            ),
                        ),
                        right=Column(literal=Literal(val_double=1.0)),
                    ),
                    label="first + 1",
                ),
            ],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="FUNCTION_FIRST and FUNCTION_LAST do not support default_value",
        ):
            EndpointTraceItemTable().execute(message)

    def test_ordered_aggregation_rejects_array_ranked_by(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_FIRST,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="variable_tag"),
                        label="first(variable_tag)",
                        ranked_by=RankedBy(
                            key=AttributeKey(type=AttributeKey.TYPE_ARRAY_STRING, name="tags"),
                        ),
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="ranked_by is not supported on array attributes",
        ):
            EndpointTraceItemTable().execute(message)

    @pytest.mark.parametrize(
        "aggregate,extrapolation_mode",
        [
            (aggregate, mode)
            for aggregate in (Function.FUNCTION_FIRST, Function.FUNCTION_LAST)
            for mode in (
                ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
                ExtrapolationMode.EXTRAPOLATION_MODE_CLIENT_ONLY,
                ExtrapolationMode.EXTRAPOLATION_MODE_SERVER_ONLY,
            )
        ],
    )
    def test_ordered_aggregation_rejects_extrapolation(
        self,
        setup_teardown: Any,
        aggregate: Function.ValueType,
        extrapolation_mode: ExtrapolationMode.ValueType,
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=aggregate,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="variable_tag"),
                        label="ordered(variable_tag)",
                        extrapolation_mode=extrapolation_mode,
                        ranked_by=RankedBy(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="sentry.timestamp"
                            ),
                        ),
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match=f"Extrapolation is not supported for {Function.Name(aggregate)}",
        ):
            EndpointTraceItemTable().execute(message)

    def test_table_with_columns_not_in_groupby_backward_compat(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MAX,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="max(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_table_with_columns_not_in_groupby(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MAX,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="max(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_order_by_non_selected_backward_compat(self) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="eap.measurement"),
                        label="avg(eap.measurment)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        aggregation=AttributeAggregation(
                            aggregate=Function.FUNCTION_MAX,
                            key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                            label="max(my.float.field)",
                            extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        )
                    )
                ),
            ],
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_order_by_non_selected(self) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"),
                        label="avg(eap.measurment)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        aggregation=AttributeAggregation(
                            aggregate=Function.FUNCTION_MAX,
                            key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                            label="max(my.float.field)",
                            extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        )
                    )
                ),
            ],
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_order_by_aggregation_backward_compat(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="eap.measurement"),
                        label="avg(eap.measurment)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        aggregation=AttributeAggregation(
                            aggregate=Function.FUNCTION_AVG,
                            key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="eap.measurement"),
                            label="avg(eap.measurment)",
                            extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        )
                    )
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)
        measurements = [v.val_double for v in response.column_values[1].results]
        assert sorted(measurements) == measurements

    def test_order_by_aggregation(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.category")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"),
                        label="avg(eap.measurment)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        aggregation=AttributeAggregation(
                            aggregate=Function.FUNCTION_AVG,
                            key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="eap.measurement"),
                            label="avg(eap.measurment)",
                            extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        )
                    )
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)
        measurements = [v.val_double for v in response.column_values[1].results]
        assert sorted(measurements) == measurements

    def test_order_by_does_not_error_if_groupby_exists(self) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp"),
                    )
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")],
        )
        EndpointTraceItemTable().execute(message)

    def test_order_by_timestamp_does_not_error_with_aggregation_and_groupby(self) -> None:
        # Regression test: an aggregation query that groups by and orders by
        # `sentry.timestamp`. `sentry.timestamp` is ordered on the raw `timestamp`
        # column for read-in-order; the GROUP BY must use the same raw column so
        # ClickHouse does not reject the query with "Column `timestamp` is not under
        # aggregate function and not in GROUP BY" (Code 215).
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp"),
                    )
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")
                    ),
                    descending=True,
                ),
            ],
        )
        EndpointTraceItemTable().execute(message)

    def test_aggregation_on_attribute_column_backward_compat(
        self,
        setup_teardown: Any,
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(
                            type=AttributeKey.TYPE_FLOAT,
                            name="custom_measurement",
                        ),
                        label="avg(custom_measurement)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)
        measurement_avg = [v.val_double for v in response.column_values[0].results][0]
        assert measurement_avg == 420

    def test_aggregation_on_attribute_column(
        self,
        setup_teardown: Any,
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="custom_measurement"),
                        label="avg(custom_measurement)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            order_by=[],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)
        measurement_avg = [v.val_double for v in response.column_values[0].results][0]
        assert measurement_avg == 420

    def test_aggregation_on_boolean_attribute(
        self,
        setup_teardown: Any,
    ) -> None:
        """Test that aggregations work correctly on TYPE_BOOLEAN attributes.

        Boolean attributes use a Map column (attributes_bool) and require
        arrayElement for access rather than SubscriptableReference.
        """
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_BOOLEAN, name="my.true.bool.field"),
                        label="count(my.true.bool.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
            ],
            order_by=[],
            limit=5,
        )
        response = EndpointTraceItemTable().execute(message)
        # All spans in setup_teardown have my.true.bool.field=True (from _DEFAULT_ATTRIBUTES)
        count_result = [v.val_double for v in response.column_values[0].results][0]
        assert count_result == _SPAN_COUNT

    def test_different_column_label_and_attr_name_backward_compat(
        self,
        setup_teardown: Any,
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                organization_id=1,
                project_ids=[1],
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                referrer="something",
                cogs_category="something",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    key=AttributeKey(name="sentry.name", type=AttributeKey.TYPE_STRING),
                    label="description",
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="sentry.duration_ms"),
                    ),
                    label="count()",
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.name")],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].attribute_name == "description"
        assert response.column_values[1].attribute_name == "count()"

    def test_different_column_label_and_attr_name(
        self,
        setup_teardown: Any,
    ) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                organization_id=1,
                project_ids=[1],
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                referrer="something",
                cogs_category="something",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    key=AttributeKey(name="sentry.name", type=AttributeKey.TYPE_STRING),
                    label="description",
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="sentry.duration_ms"),
                    ),
                    label="count()",
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.name")],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].attribute_name == "description"
        assert response.column_values[1].attribute_name == "count()"

    def test_cast_bug(self, setup_teardown: Any) -> None:
        """
        This test was added because the following request was causing a bug. The test was added when the bug was fixed.

        Specifically the bug was related to the 2nd and 3rd columns of the request:
        "type": "TYPE_INT", "name": "attr_num[foo]
        "type": "TYPE_BOOLEAN", "name": "attr_num[foo]
        and how alias was added to CAST.
        """

        err_req = {
            "meta": {
                "organizationId": "1",
                "referrer": "api.organization-events",
                "projectIds": ["1"],
                "startTimestamp": START_TIMESTAMP.ToJsonString(),
                "endTimestamp": END_TIMESTAMP.ToJsonString(),
                "traceItemType": "TRACE_ITEM_TYPE_SPAN",
            },
            "columns": [
                {
                    "key": {"type": "TYPE_STRING", "name": "sentry.name"},
                    "label": "description",
                },
                {
                    "key": {"type": "TYPE_INT", "name": "attr_num[foo]"},
                    "label": "tags[foo,number]",
                },
                {
                    "key": {"type": "TYPE_BOOLEAN", "name": "attr_num[foo]"},
                    "label": "tags[foo,boolean]",
                },
                {
                    "key": {"type": "TYPE_STRING", "name": "attr_str[foo]"},
                    "label": "tags[foo,string]",
                },
                {
                    "key": {"type": "TYPE_STRING", "name": "attr_str[foo]"},
                    "label": "tags[foo]",
                },
                {
                    "key": {"type": "TYPE_STRING", "name": "sentry.span_id"},
                    "label": "id",
                },
                {
                    "key": {"type": "TYPE_STRING", "name": "project.name"},
                    "label": "project.name",
                },
                {
                    "aggregation": {
                        "aggregate": "FUNCTION_COUNT",
                        "key": {"type": "TYPE_STRING", "name": "sentry.name"},
                    },
                    "label": "count()",
                },
            ],
            "orderBy": [
                {
                    "column": {
                        "key": {"type": "TYPE_STRING", "name": "sentry.name"},
                        "label": "description",
                    }
                }
            ],
            "groupBy": [
                {"type": "TYPE_STRING", "name": "sentry.name"},
                {"type": "TYPE_INT", "name": "attr_num[foo]"},
                {"type": "TYPE_BOOLEAN", "name": "attr_num[foo]"},
                {"type": "TYPE_STRING", "name": "attr_str[foo]"},
                {"type": "TYPE_STRING", "name": "attr_str[foo]"},
                {"type": "TYPE_STRING", "name": "sentry.span_id"},
                {"type": "TYPE_STRING", "name": "project.name"},
            ],
            "virtualColumnContexts": [
                {
                    "fromColumnName": "sentry.project_id",
                    "toColumnName": "project.name",
                    "valueMap": {"4554989665714177": "bar"},
                }
            ],
        }
        err_msg = ParseDict(err_req, TraceItemTableRequest())
        # just ensuring it doesnt raise an exception
        EndpointTraceItemTable().execute(err_msg)

    def test_table_with_disallowed_group_by_columns(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="location")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_table_with_group_by_columns_without_aggregation(self, setup_teardown: Any) -> None:
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="timestamp")),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="timestamp")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="timestamp"))
                ),
            ],
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_aggregation_filter_without_aggregation_or_group_by(self, setup_teardown: Any) -> None:
        """An aggregation_filter (HAVING) with no aggregate column and no group_by must be
        rejected in validation rather than reaching ClickHouse (Code 215). SNUBA-BNG."""
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location")),
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"))
                ),
            ],
            aggregation_filter=AggregationFilter(
                comparison_filter=AggregationComparisonFilter(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="count()",
                    ),
                    op=AggregationComparisonFilter.OP_EQUALS,
                    val=644,
                )
            ),
            limit=5,
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_table_with_no_columns(self, setup_teardown: Any) -> None:
        """Test that a request with no columns raises a validation error."""
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[],  # Empty columns - should trigger validation error
            limit=5,
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="At least one column must be specified in the request",
        ):
            EndpointTraceItemTable().execute(message)

    def test_aggregation_filter_basic_backward_compat(self) -> None:
        """
        This test ensures that aggregates are properly filtered out
        when using an aggregation filter `val > 350`.
        """
        # first I write new messages with different value of kylestags,
        # theres a different number of messages for each tag so that
        # each will have a different sum value when i do aggregate
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME + timedelta(minutes=1)
        messages = (
            [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val1")},
                )
                for _ in range(3)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val2")},
                )
                for i in range(12)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val3")},
                )
                for i in range(30)
            ]
        )
        write_raw_unprocessed_events(items_storage, messages)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="sum(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"))
                ),
            ],
            aggregation_filter=AggregationFilter(
                comparison_filter=AggregationComparisonFilter(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="this-doesnt-matter-and-can-be-left-out",
                    ),
                    op=AggregationComparisonFilter.OP_GREATER_THAN,
                    val=350,
                )
            ),
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(val_double=1214.4),
                    AttributeValue(val_double=3036),
                ],
            ),
        ]

    def test_aggregation_filter_basic(self) -> None:
        """
        This test ensures that aggregates are properly filtered out
        when using an aggregation filter `val > 350`.
        """
        # first I write new messages with different value of kylestags,
        # theres a different number of messages for each tag so that
        # each will have a different sum value when i do aggregate
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = (
            [
                gen_item_message(
                    msg_timestamp,
                    attributes={
                        "kylestag": AnyValue(string_value="val1"),
                    },
                )
                for i in range(3)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val2")},
                )
                for i in range(12)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val3")},
                )
                for i in range(30)
            ]
        )
        write_raw_unprocessed_events(items_storage, messages)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="sum(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"))
                ),
            ],
            aggregation_filter=AggregationFilter(
                comparison_filter=AggregationComparisonFilter(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="this-doesnt-matter-and-can-be-left-out",
                    ),
                    op=AggregationComparisonFilter.OP_GREATER_THAN,
                    val=350,
                )
            ),
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(val_double=1214.4),
                    AttributeValue(val_double=3036),
                ],
            ),
        ]

    def test_conditional_aggregation_in_select(self, setup_teardown: Any) -> None:
        """
        This test sums only if the traceitem contains kylestag = val2
        """
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = (
            [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val1")},
                )
                for i in range(3)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val2")},
                )
                for i in range(4)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val3")},
                )
                for i in range(3)
            ]
        )
        write_raw_unprocessed_events(items_storage, messages)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")),
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="sum(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        filter=TraceItemFilter(
                            comparison_filter=ComparisonFilter(
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"),
                                op=ComparisonFilter.OP_EQUALS,
                                value=AttributeValue(val_str="val2"),
                            )
                        ),
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"))
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val1"),
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                    AttributeValue(is_null=True),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(is_null=True),
                    AttributeValue(val_double=404.8),
                    AttributeValue(is_null=True),
                    AttributeValue(is_null=True),
                ],
            ),
        ]

    def test_reliability_with_conditional_aggregation(self) -> None:
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = [
            gen_item_message(
                msg_timestamp,
                server_sample_rate=0.1,
            ),
            gen_item_message(
                msg_timestamp,
                server_sample_rate=0.85,
            ),
        ]
        write_raw_unprocessed_events(items_storage, messages)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(
                            type=AttributeKey.TYPE_DOUBLE, name="sentry.sampling_factor"
                        ),
                        label="avg_sample(sampling_factor)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                    label="avg_sample(sampling_factor)",
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="sentry.duration_ms"),
                        label="count()",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
                    ),
                    label="count()",
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_MIN,
                        key=AttributeKey(
                            type=AttributeKey.TYPE_DOUBLE, name="sentry.sampling_factor"
                        ),
                        label="min(sampling_factor)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
                    ),
                    label="min(sampling_factor)",
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COUNT,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="sentry.duration_ms"),
                        label="count_sample()",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
                    ),
                    label="count_sample()",
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="avg_sample(sampling_factor)",
                results=[
                    AttributeValue(val_double=0.475),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="count()",
                results=[
                    AttributeValue(val_double=11),
                ],
                reliabilities=[Reliability.RELIABILITY_LOW],
            ),
            TraceItemColumnValues(
                attribute_name="min(sampling_factor)",
                results=[
                    AttributeValue(val_double=0.1),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="count_sample()",
                results=[
                    AttributeValue(val_double=11),
                ],
                reliabilities=[Reliability.RELIABILITY_LOW],
            ),
        ]

    def test_aggregation_filter_and_or_backward_compat(self, setup_teardown: Any) -> None:
        """
        This test ensures that aggregates are properly filtered out
        when using an aggregation filter `val > 350 and val > 350`.

        It also tests `val > 350 or val < 350`.
        """
        # first I write new messages with different value of kylestags,
        # theres a different number of messages for each tag so that
        # each will have a different sum value when i do aggregate
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = (
            [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val1")},
                )
                for i in range(3)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val2")},
                )
                for i in range(12)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val3")},
                )
                for i in range(30)
            ]
        )
        write_raw_unprocessed_events(items_storage, messages)

        base_message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="sum(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"))
                ),
            ],
            aggregation_filter=AggregationFilter(  # same filter on both sides of the and
                and_filter=AggregationAndFilter(
                    filters=[
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_FLOAT,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_GREATER_THAN,
                                val=350,
                            )
                        ),
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_FLOAT,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_GREATER_THAN,
                                val=350,
                            )
                        ),
                    ]
                )
            ),
        )
        response = EndpointTraceItemTable().execute(base_message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(val_double=1214.4),
                    AttributeValue(val_double=3036),
                ],
            ),
        ]

        # now try with an or filter
        base_message.aggregation_filter.CopyFrom(
            AggregationFilter(
                or_filter=AggregationOrFilter(
                    filters=[
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_FLOAT,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_GREATER_THAN,
                                val=350,
                            )
                        ),
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_FLOAT,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_LESS_THAN,
                                val=350,
                            )
                        ),
                    ]
                )
            )
        )
        response = EndpointTraceItemTable().execute(base_message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val1"),
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(val_double=303.6),
                    AttributeValue(val_double=1214.4),
                    AttributeValue(val_double=3036),
                ],
            ),
        ]

    def test_aggregation_filter_with_key_and_formula_fails(self) -> None:
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(
                TraceItemTableRequest(
                    meta=RequestMeta(
                        project_ids=[1, 2, 3],
                        organization_id=1,
                        cogs_category="something",
                        referrer="something",
                        start_timestamp=START_TIMESTAMP,
                        end_timestamp=END_TIMESTAMP,
                        trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                    ),
                    filter=TraceItemFilter(
                        exists_filter=ExistsFilter(
                            key=AttributeKey(type=AttributeKey.TYPE_STRING, name="t1")
                        )
                    ),
                    columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="t2"))],
                    aggregation_filter=AggregationFilter(
                        comparison_filter=AggregationComparisonFilter(
                            aggregation=AttributeAggregation(
                                label="sum(my.float.field)",
                            ),
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_SUM,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_FLOAT, name="my.float.field"
                                ),
                                label="sum(my.float.field)",
                                extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                            ),
                            formula=Column.BinaryFormula(
                                left=Column(
                                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="t1")
                                ),
                                right=Column(
                                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="t2")
                                ),
                                op=Column.BinaryFormula.OP_DIVIDE,
                            ),
                            op=AggregationComparisonFilter.OP_GREATER_THAN,
                            val=350,
                        )
                    ),
                )
            )

    def test_aggregation_filter_and_or(self, setup_teardown: Any) -> None:
        """
        This test ensures that aggregates are properly filtered out
        when using an aggregation filter `val > 350 and val > 350`.

        It also tests `val > 350 or val < 350`.
        """
        # first I write new messages with different value of kylestags,
        # theres a different number of messages for each tag so that
        # each will have a different sum value when i do aggregate
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = (
            [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val1")},
                )
                for i in range(3)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val2")},
                )
                for i in range(12)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val3")},
                )
                for i in range(30)
            ]
        )
        write_raw_unprocessed_events(items_storage, messages)

        base_message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="my.float.field"),
                        label="sum(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"))
                ),
            ],
            aggregation_filter=AggregationFilter(  # same filter on both sides of the and
                and_filter=AggregationAndFilter(
                    filters=[
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_GREATER_THAN,
                                val=350,
                            )
                        ),
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_GREATER_THAN,
                                val=350,
                            )
                        ),
                    ]
                )
            ),
        )
        response = EndpointTraceItemTable().execute(base_message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(val_double=1214.4),
                    AttributeValue(val_double=3036),
                ],
            ),
        ]

        # now try with an or filter
        base_message.aggregation_filter.CopyFrom(
            AggregationFilter(
                or_filter=AggregationOrFilter(
                    filters=[
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_GREATER_THAN,
                                val=350,
                            )
                        ),
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_LESS_THAN,
                                val=350,
                            )
                        ),
                    ]
                )
            )
        )
        response = EndpointTraceItemTable().execute(base_message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kylestag",
                results=[
                    AttributeValue(val_str="val1"),
                    AttributeValue(val_str="val2"),
                    AttributeValue(val_str="val3"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(my.float.field)",
                results=[
                    AttributeValue(val_double=303.6),
                    AttributeValue(val_double=1214.4),
                    AttributeValue(val_double=3036),
                ],
            ),
        ]

    def test_bad_aggregation_filter(self, setup_teardown: Any) -> None:
        """
        This test ensures that an error is raised when the aggregation filter is invalid.
        It tests a case where AttributeAggregation is set improperly.
        And it tests a case where an and filter has only one filter.
        """
        # first I write new messages with different value of kylestags,
        # theres a different number of messages for each tag so that
        # each will have a different sum value when i do aggregate
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = (
            [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val1")},
                )
                for i in range(3)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val2")},
                )
                for i in range(12)
            ]
            + [
                gen_item_message(
                    msg_timestamp,
                    attributes={"kylestag": AnyValue(string_value="val3")},
                )
                for i in range(30)
            ]
        )
        write_raw_unprocessed_events(items_storage, messages)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="my.float.field"),
                        label="sum(my.float.field)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kylestag"))
                ),
            ],
            aggregation_filter=AggregationFilter(
                comparison_filter=AggregationComparisonFilter(
                    aggregation=AttributeAggregation(
                        label="sum(my.float.field)",
                    ),
                    op=AggregationComparisonFilter.OP_GREATER_THAN,
                    val=350,
                )
            ),
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

        # now do an and filter has only one filter
        message.aggregation_filter.CopyFrom(
            AggregationFilter(
                and_filter=AggregationAndFilter(
                    filters=[
                        AggregationFilter(
                            comparison_filter=AggregationComparisonFilter(
                                aggregation=AttributeAggregation(
                                    aggregate=Function.FUNCTION_SUM,
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_FLOAT,
                                        name="my.float.field",
                                    ),
                                ),
                                op=AggregationComparisonFilter.OP_LESS_THAN,
                                val=350,
                            )
                        ),
                    ]
                )
            )
        )
        with pytest.raises(BadSnubaRPCRequestException):
            EndpointTraceItemTable().execute(message)

    def test_aggregation_filter_with_binary_formula(self) -> None:
        """
        This test ensures that BinaryFormula can be used in aggregation_filter
        to filter groups based on calculated aggregation results (like failure rate).
        This simulates a SQL HAVING clause with complex expressions.
        """
        # Write test data with different success/failure patterns for different services
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)

        # Service A: High success rate (9 success, 1 failure = 10% failure rate)
        service_a_messages = [
            gen_item_message(
                msg_timestamp,
                attributes={
                    "service_name": AnyValue(string_value="service_a"),
                    "status": AnyValue(string_value="success"),
                },
            )
            for _ in range(9)
        ] + [
            gen_item_message(
                msg_timestamp,
                attributes={
                    "service_name": AnyValue(string_value="service_a"),
                    "status": AnyValue(string_value="failure"),
                },
            )
            for _ in range(1)
        ]

        # Service B: Medium failure rate (6 success, 4 failure = 40% failure rate)
        service_b_messages = [
            gen_item_message(
                msg_timestamp,
                attributes={
                    "service_name": AnyValue(string_value="service_b"),
                    "status": AnyValue(string_value="success"),
                },
            )
            for _ in range(6)
        ] + [
            gen_item_message(
                msg_timestamp,
                attributes={
                    "service_name": AnyValue(string_value="service_b"),
                    "status": AnyValue(string_value="failure"),
                },
            )
            for _ in range(4)
        ]

        # Service C: High failure rate (2 success, 8 failure = 80% failure rate)
        service_c_messages = [
            gen_item_message(
                msg_timestamp,
                attributes={
                    "service_name": AnyValue(string_value="service_c"),
                    "status": AnyValue(string_value="success"),
                },
            )
            for _ in range(2)
        ] + [
            gen_item_message(
                msg_timestamp,
                attributes={
                    "service_name": AnyValue(string_value="service_c"),
                    "status": AnyValue(string_value="failure"),
                },
            )
            for _ in range(8)
        ]

        all_messages = service_a_messages + service_b_messages + service_c_messages
        write_raw_unprocessed_events(items_storage, all_messages)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="service_name")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="service_name")),
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_DIVIDE,
                        left=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="status"),
                                filter=TraceItemFilter(
                                    comparison_filter=ComparisonFilter(
                                        key=AttributeKey(
                                            type=AttributeKey.TYPE_STRING, name="status"
                                        ),
                                        op=ComparisonFilter.OP_EQUALS,
                                        value=AttributeValue(val_str="failure"),
                                    )
                                ),
                                label="failure_count",
                            ),
                        ),
                        right=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="status"),
                                label="total_count",
                            ),
                        ),
                    ),
                    label="failure_rate",
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="service_name")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="service_name")
                    )
                ),
            ],
            aggregation_filter=AggregationFilter(
                comparison_filter=AggregationComparisonFilter(
                    # Using the actual failure rate formula instead of placeholder
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_DIVIDE,
                        left=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="status"),
                                filter=TraceItemFilter(
                                    comparison_filter=ComparisonFilter(
                                        key=AttributeKey(
                                            type=AttributeKey.TYPE_STRING, name="status"
                                        ),
                                        op=ComparisonFilter.OP_EQUALS,
                                        value=AttributeValue(val_str="failure"),
                                    )
                                ),
                                label="failure_count",
                            ),
                        ),
                        right=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="status"),
                                label="total_count",
                            ),
                        ),
                    ),
                    op=AggregationComparisonFilter.OP_GREATER_THAN,
                    val=0.3,  # Filter for failure rate > 30%
                )
            ),
        )
        response = EndpointTraceItemTable().execute(message)

        expected_response_column_values = [
            TraceItemColumnValues(
                attribute_name="service_name",
                results=[
                    AttributeValue(val_str="service_b"),
                    AttributeValue(val_str="service_c"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="failure_rate",
                results=[
                    AttributeValue(val_double=0.4),  # 4/10 = 40%
                    AttributeValue(val_double=0.8),  # 8/10 = 80%
                ],
            ),
        ]
        assert response.column_values == expected_response_column_values

    def test_offset_pagination(self, setup_teardown: Any) -> None:
        def make_request(page_token: PageToken) -> TraceItemTableRequest:
            return TraceItemTableRequest(
                meta=RequestMeta(
                    project_ids=[1, 2, 3],
                    organization_id=1,
                    cogs_category="something",
                    referrer="something",
                    start_timestamp=START_TIMESTAMP,
                    end_timestamp=END_TIMESTAMP,
                    request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                    trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                ),
                columns=[
                    Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp"))
                ],
                order_by=[
                    TraceItemTableRequest.OrderBy(
                        column=Column(
                            key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")
                        )
                    )
                ],
                limit=5,
                page_token=page_token,
            )

        last_timestamp: datetime | None = None

        response = EndpointTraceItemTable().execute(make_request(PageToken(offset=0)))

        assert response.page_token == PageToken(offset=5)
        assert len(response.column_values) == 1
        assert response.column_values[0].attribute_name == "sentry.timestamp"

        # check that the timestamps in the results are in strictly increasing order
        for val in response.column_values[0].results:
            time = datetime.fromisoformat(val.val_str)
            if last_timestamp:
                assert time > last_timestamp
            else:
                last_timestamp = time

        assert last_timestamp is not None

        response = EndpointTraceItemTable().execute(make_request(PageToken(offset=5)))

        assert response.page_token == PageToken(offset=10)
        assert len(response.column_values) == 1
        assert response.column_values[0].attribute_name == "sentry.timestamp"

        # check that the timestamps in the results are in strictly increasing order
        # relative to the results from the first page
        for val in response.column_values[0].results:
            time = datetime.fromisoformat(val.val_str)
            assert time > last_timestamp

    def test_sparse_aggregate(self) -> None:
        """
        This test ensures that when aggregates are done, groups that dont have the attribute being
        aggregated over are not included in the response.

        ex:
        this should not return
        animal_type   |   sum(wing.count)
        bird          |   64
        chicken       |   12
        dog           |   0
        cat           |   0

        it should instead return
        animal_type   |   sum(wing.count)
        bird          |   64
        chicken       |   12

        because the dog and cat columns dont have attribute "wing.count"
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"animal_type": "bird", "wing.count": 2}, 10)
        write_eap_item(span_ts, {"animal_type": "chicken", "wing.count": 2}, 5)
        write_eap_item(span_ts, {"animal_type": "cat"}, 12)
        write_eap_item(span_ts, {"animal_type": "dog", "bark.db": 100}, 2)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="animal_type")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="animal_type")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="wing.count"),
                        label="sum(wing.count)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_SUM,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="bark.db"),
                        label="sum(bark.db)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="animal_type")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="animal_type")
                    )
                ),
            ],
            limit=50,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="animal_type",
                results=[
                    AttributeValue(val_str="bird"),
                    AttributeValue(val_str="chicken"),
                    AttributeValue(val_str="dog"),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(wing.count)",
                results=[
                    AttributeValue(val_double=20),
                    AttributeValue(val_double=10),
                    AttributeValue(is_null=True),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="sum(bark.db)",
                results=[
                    AttributeValue(is_null=True),
                    AttributeValue(is_null=True),
                    AttributeValue(val_double=200),
                ],
            ),
        ]

    def test_agg_formula(self, setup_teardown: Any) -> None:
        """
        ensures formulas of aggregates work
        ex sum(my_attribute) / count(my_attribute)
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"kyles_measurement": 6}, 10)
        write_eap_item(span_ts, {"kyles_measurement": 7}, 2)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="kyles_measurement")
                )
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_DIVIDE,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_SUM,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="kyles_measurement",
                                ),
                            ),
                            label="sum(kyles_measurement)",
                        ),
                        right=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="kyles_measurement",
                                ),
                            ),
                            label="count(kyles_measurement)",
                        ),
                    ),
                    label="sum(kyles_measurement) / count(kyles_measurement)",
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="sum(kyles_measurement) / count(kyles_measurement)",
                results=[
                    AttributeValue(val_double=(74 / 12)),
                ],
            ),
        ]

    def test_formula_with_null_value(self, setup_teardown: Any) -> None:
        """
        ensures formulas of aggregates work
        ex sum(my_attribute) / count(my_attribute)
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"metric_1": 6}, 10)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_ADD,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_SUM,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="metric_1",
                                ),
                            ),
                            label="sum(metric_1)",
                        ),
                        right=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="metric_2",
                                ),
                            ),
                            label="count(metric_2)",
                        ),
                    ),
                    label="sum(metric_1) + count(metric_2)",
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="sum(metric_1) + count(metric_2)",
                results=[
                    AttributeValue(is_null=True),
                ],
            ),
        ]

    def test_formula_with_default_value(self, setup_teardown: Any) -> None:
        """
        ensures formulas of aggregates work
        ex sum(my_attribute) / count(my_attribute)
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"metric_1": 6}, 10)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_ADD,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_SUM,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="metric_1",
                                ),
                            ),
                            label="sum(metric_1)",
                        ),
                        right=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="metric_2",
                                ),
                                default_value_int64=1337,
                            ),
                            label="count(metric_2)",
                        ),
                    ),
                    label="sum(metric_1) + count(metric_2)",
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="sum(metric_1) + count(metric_2)",
                results=[
                    AttributeValue(val_double=1397),
                ],
            ),
        ]

    def test_non_agg_formula(self, setup_teardown: Any) -> None:
        """
        ensures formulas of non-aggregates work
        ex: my_attribute + my_other_attribute
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"kyles_measurement": -1, "my_other_attribute": 1}, 4)
        write_eap_item(span_ts, {"kyles_measurement": 3, "my_other_attribute": 2}, 2)
        write_eap_item(span_ts, {"kyles_measurement": 10, "my_other_attribute": 3}, 1)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="kyles_measurement")
                )
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_ADD,
                        left=Column(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="kyles_measurement"
                            )
                        ),
                        right=Column(
                            key=AttributeKey(
                                type=AttributeKey.TYPE_DOUBLE, name="my_other_attribute"
                            )
                        ),
                    ),
                    label="kyles_measurement + my_other_attribute",
                ),
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        formula=Column.BinaryFormula(
                            op=Column.BinaryFormula.OP_ADD,
                            left=Column(
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="kyles_measurement",
                                )
                            ),
                            right=Column(
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="my_other_attribute",
                                )
                            ),
                        ),
                        label="kyles_measurement + my_other_attribute",
                    )
                ),
            ],
            limit=50,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="kyles_measurement + my_other_attribute",
                results=[
                    AttributeValue(val_double=0),
                    AttributeValue(val_double=0),
                    AttributeValue(val_double=0),
                    AttributeValue(val_double=0),
                    AttributeValue(val_double=5),
                    AttributeValue(val_double=5),
                    AttributeValue(val_double=13),
                ],
            ),
        ]

    def test_not_filter(setup_teardown: Any) -> None:
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"attr1": "value1"}, 10)
        write_eap_item(span_ts, {"attr1": "value1", "attr2": "value2"}, 10)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="attr1")),
            ],
            filter=TraceItemFilter(
                not_filter=NotFilter(
                    filters=[
                        TraceItemFilter(
                            exists_filter=ExistsFilter(
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="attr2")
                            )
                        )
                    ]
                )
            ),
            limit=50,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="attr1",
                results=[AttributeValue(val_str="value1") for _ in range(10)],
            ),
        ]

    def test_nonexistent_attribute(self) -> None:
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"animal_type": "duck"}, 10)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="nonexistent_string")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_INT, name="nonexistent_int")),
            ],
            limit=50,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="nonexistent_string",
                results=[AttributeValue(is_null=True) for _ in range(10)],
            ),
            TraceItemColumnValues(
                attribute_name="nonexistent_int",
                results=[AttributeValue(is_null=True) for _ in range(10)],
            ),
        ]

    def test_calculate_http_response_rate(self) -> None:
        for i in range(9):
            span_ts = BASE_TIME - timedelta(seconds=i + 1)
            write_eap_item(span_ts, {"http.status_code": "200"}, 10)
        for i in range(10):
            span_ts = BASE_TIME - timedelta(seconds=i + 1)
            write_eap_item(span_ts, {"http.status_code": "502"}, 1)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    label="http_response_rate_5",
                    formula=Column.BinaryFormula(
                        left=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(
                                    name="http.status_code",
                                    type=AttributeKey.TYPE_STRING,
                                ),
                                filter=TraceItemFilter(
                                    comparison_filter=ComparisonFilter(
                                        key=AttributeKey(
                                            name="http.status_code",
                                            type=AttributeKey.TYPE_STRING,
                                        ),
                                        op=ComparisonFilter.OP_IN,
                                        value=AttributeValue(
                                            val_array=Array(
                                                values=[
                                                    AttributeValue(val_str="500"),
                                                    AttributeValue(val_str="502"),
                                                    AttributeValue(val_str="504"),
                                                ],
                                            ),
                                        ),
                                    )
                                ),
                                label="error_request_count",
                                extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                            ),
                        ),
                        op=Column.BinaryFormula.OP_DIVIDE,
                        right=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(
                                    name="http.status_code",
                                    type=AttributeKey.TYPE_STRING,
                                ),
                                label="total_request_count",
                                extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                            ),
                        ),
                    ),
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="http_response_rate_5",
                results=[AttributeValue(val_double=0.1)],
            ),
        ]

    def test_formula_aggregation(self) -> None:
        write_eap_item(BASE_TIME, {"kyles_tag": "a", "const_1": 1}, 10)
        write_eap_item(BASE_TIME, {"kyles_tag": "b", "const_1": 1}, 5)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    label="count / avg",
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_DIVIDE,
                        left=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_COUNT,
                                key=AttributeKey(
                                    name="const_1",
                                    type=AttributeKey.TYPE_INT,
                                ),
                                label="count",
                            ),
                        ),
                        right=Column(
                            conditional_aggregation=AttributeConditionalAggregation(
                                aggregate=Function.FUNCTION_AVERAGE,
                                key=AttributeKey(
                                    name="const_1",
                                    type=AttributeKey.TYPE_INT,
                                ),
                                label="avg",
                            ),
                        ),
                    ),
                ),
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kyles_tag")),
            ],
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kyles_tag")
                )
            ),
            group_by=[
                AttributeKey(type=AttributeKey.TYPE_STRING, name="kyles_tag"),
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="kyles_tag"))
                )
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="count / avg",
                results=[
                    AttributeValue(val_double=10),
                    AttributeValue(val_double=5),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="kyles_tag",
                results=[AttributeValue(val_str="a"), AttributeValue(val_str="b")],
            ),
        ]

    def test_item_id_column(self) -> None:
        write_eap_item(
            BASE_TIME,
            item_id=int("123456781234567d", 16).to_bytes(16, byteorder="little"),
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
            ],
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id"),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_str="123456781234567d"),
                )
            ),
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="sentry.item_id",
                results=[AttributeValue(val_str="123456781234567d")],
            )
        ]

    def test_literal(self) -> None:
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"measurement": 2}, 10)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="measurement")
                )
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_DIVIDE,
                        left=Column(
                            aggregation=AttributeAggregation(
                                aggregate=Function.FUNCTION_SUM,
                                key=AttributeKey(
                                    type=AttributeKey.TYPE_DOUBLE,
                                    name="measurement",
                                ),
                            ),
                            label="sum(measurement)",
                        ),
                        right=Column(
                            literal=Literal(
                                val_double=5,
                            ),
                            label="5",
                        ),
                    ),
                    label="sum(measurement) / 5",
                ),
            ],
            limit=1,
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="sum(measurement) / 5",
                results=[
                    AttributeValue(val_double=(20 / 5)),
                ],
            ),
        ]

    def test_virtual_column_with_missing_attribute(self) -> None:
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"attr1": "1"}, 10)
        write_eap_item(span_ts, {"attr2": "2"}, 5)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="attr1_virtual")),
            ],
            virtual_column_contexts=[
                VirtualColumnContext(
                    from_column_name="attr1",
                    to_column_name="attr1_virtual",
                    value_map={
                        "1": "a",
                        "2": "b",
                    },
                    default_value="default",
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert sorted(response.column_values[0].results, key=lambda x: x.val_str) == [
            AttributeValue(val_str="a") for _ in range(10)
        ] + [AttributeValue(val_str="default") for _ in range(5)]

    def test_virtual_column_filter_uses_value_map(self) -> None:
        # Regression: a filter on a virtual column must compare against the mapped
        # value. Map-backed filters build arrayElement(attributes_string, key)
        # directly (see _map_backed_operands), so _apply_virtual_columns has to
        # rewrite that form too, not only the SubscriptableReference used by
        # SELECT / group by — otherwise the filter matches the raw key/value and
        # returns nothing.
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"device.class": "1"}, 3)
        write_eap_item(span_ts, {"device.class": "2"}, 5)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class.label")),
            ],
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class.label"),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_str="low"),
                )
            ),
            virtual_column_contexts=[
                VirtualColumnContext(
                    from_column_name="device.class",
                    to_column_name="device.class.label",
                    value_map={"1": "low", "2": "medium"},
                    default_value="Unknown",
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].results == [
            AttributeValue(val_str="low") for _ in range(3)
        ]

    def test_virtual_column_like_filter_uses_backing_existence(self) -> None:
        # LIKE (and null / default-value guards) build a has(mapKeys(...)) existence
        # check on the request key; for a virtual column that key is absent in
        # storage, so _apply_virtual_columns must rewrite the existence guard to
        # the backing column too — otherwise it matches nothing.
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"device.class": "1"}, 3)
        write_eap_item(span_ts, {"device.class": "2"}, 5)
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class.label")),
            ],
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class.label"),
                    op=ComparisonFilter.OP_LIKE,
                    value=AttributeValue(val_str="%low%"),
                )
            ),
            virtual_column_contexts=[
                VirtualColumnContext(
                    from_column_name="device.class",
                    to_column_name="device.class.label",
                    value_map={"1": "low", "2": "medium"},
                    default_value="Unknown",
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values[0].results == [
            AttributeValue(val_str="low") for _ in range(3)
        ]

    def test_normal_mode_end_to_end(self) -> None:
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = [
            gen_item_message(
                msg_timestamp,
                attributes={"endtoend": AnyValue(string_value="endtoend")},
            )
            for _ in range(3600)
        ]
        write_raw_unprocessed_events(items_storage, messages)

        best_effort_message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                downsampled_storage_config=DownsampledStorageConfig(
                    mode=DownsampledStorageConfig.MODE_NORMAL
                ),
            ),
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="endtoend"))],
        )
        EndpointTraceItemTable().execute(best_effort_message)

    def test_low_priority_mode_end_to_end(self) -> None:
        from sentry_options.testing import override_options

        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = [
            gen_item_message(
                msg_timestamp,
                attributes={"endtoend": AnyValue(string_value="endtoend")},
            )
            for _ in range(3600)
        ]
        write_raw_unprocessed_events(items_storage, messages)
        with override_options("snuba", {"low_priority_tier": 64}):
            message = TraceItemTableRequest(
                meta=RequestMeta(
                    project_ids=[1, 2, 3],
                    organization_id=1,
                    cogs_category="something",
                    referrer="something",
                    start_timestamp=START_TIMESTAMP,
                    end_timestamp=END_TIMESTAMP,
                    request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                    trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                    debug=True,
                    downsampled_storage_config=DownsampledStorageConfig(
                        mode=DownsampledStorageConfig.MODE_LOW_PRIORITY
                    ),
                ),
                columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="endtoend"))],
            )
            response = EndpointTraceItemTable().execute(message)
            sql = response.meta.query_info[0].metadata.sql
            # suffix differs between local and distributed test modes
            assert "FROM eap_items_1_downsample_64" in sql

    def test_downsampling_uses_hexintcolumnprocessor(self) -> None:
        items_storage = get_writable_storage(StorageKey("eap_items"))
        msg_timestamp = BASE_TIME - timedelta(minutes=1)
        messages = [
            gen_item_message(
                msg_timestamp,
                attributes={"endtoend": AnyValue(string_value="endtoend")},
            )
            for _ in range(3600)
        ]
        write_raw_unprocessed_events(items_storage, messages)

        best_effort_message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                request_id="be3123b3-2e5d-4eb9-bb48-f38eaa9e8480",
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
                downsampled_storage_config=DownsampledStorageConfig(
                    mode=DownsampledStorageConfig.MODE_BEST_EFFORT
                ),
            ),
            columns=[
                Column(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.span_id"),
                    label="id",
                ),
            ],
        )

        # ensures we don't get DB::Exception: Illegal type UInt128 of argument of function right
        EndpointTraceItemTable().execute(best_effort_message)

    @pytest.mark.redis_db
    def test_non_existant_attribute_filter(self) -> None:
        """
        This test filters by env != "prod" and ensures that both "env"="dev" and "env"=None (attribute doesnt exist on the span) are returned.
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"env": "prod", "num_cats": 1})
        write_eap_item(span_ts, {"env": "dev", "num_cats": 2})
        write_eap_item(span_ts, {"num_cats": 3})

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="env"),
                    op=ComparisonFilter.OP_NOT_EQUALS,
                    value=AttributeValue(val_str="prod"),
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="env")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_INT, name="num_cats")),
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="env"))
                )
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="env",
                results=[
                    AttributeValue(val_str="dev"),
                    AttributeValue(is_null=True),
                ],
            ),
            TraceItemColumnValues(
                attribute_name="num_cats",
                results=[
                    AttributeValue(val_int=2),
                    AttributeValue(val_int=3),
                ],
            ),
        ]

    def test_formula_default(self) -> None:
        """
        ensures default values in formulas work
        """
        span_ts = BASE_TIME - timedelta(minutes=1)
        write_eap_item(span_ts, {"numerator": 10, "denominator": 2})
        write_eap_item(span_ts, {"numerator": 5})
        write_eap_item(span_ts, {"numerator": 1, "denominator": 0})

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    formula=Column.BinaryFormula(
                        op=Column.BinaryFormula.OP_DIVIDE,
                        left=Column(key=AttributeKey(type=AttributeKey.TYPE_INT, name="numerator")),
                        right=Column(
                            key=AttributeKey(type=AttributeKey.TYPE_INT, name="denominator")
                        ),
                        default_value_double=0.0,
                    ),
                    label="myformula",
                )
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        formula=Column.BinaryFormula(
                            op=Column.BinaryFormula.OP_DIVIDE,
                            left=Column(
                                key=AttributeKey(type=AttributeKey.TYPE_INT, name="numerator")
                            ),
                            right=Column(
                                key=AttributeKey(type=AttributeKey.TYPE_INT, name="denominator")
                            ),
                            default_value_double=0.0,
                        ),
                        label="myformula",
                    )
                )
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        # With NULL-safe division, both NULL denominator and division by zero return the default (0.0)
        # Results ordered ascending: 0.0 (null denom), 0.0 (div by zero), 5.0 (10/2)
        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name="myformula",
                results=[
                    AttributeValue(val_double=0.0),
                    AttributeValue(val_double=0.0),
                    AttributeValue(val_double=5),
                ],
            ),
        ]

    def test_coalesce_attributes(self) -> None:
        deprecated_attribute = "ai.model_id"
        canonical_replacement = _resolve_canonical(deprecated_attribute)
        assert deprecated_attribute != canonical_replacement

        # we write the old attribute name
        span_ts = BASE_TIME + timedelta(minutes=1)
        write_eap_item(span_ts, {deprecated_attribute: "sentaur"})

        # we query and filter on the new attribute name
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_STRING,
                        name=canonical_replacement,
                    ),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_str="sentaur"),
                )
            ),
            columns=[
                Column(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_STRING,
                        name=canonical_replacement,
                    )
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)

        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name=canonical_replacement,
                results=[
                    AttributeValue(val_str="sentaur"),
                ],
            ),
        ]

    def test_exists_filter_on_coalesced_deprecated_key(self) -> None:
        """exists_filter on a canonical key must match spans that only have the deprecated key."""
        deprecated_attribute = "ai.model_id"
        canonical_replacement = _resolve_canonical(deprecated_attribute)
        assert deprecated_attribute != canonical_replacement

        span_ts = BASE_TIME + timedelta(minutes=1)
        write_eap_item(span_ts, {deprecated_attribute: "sentaur"})

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_STRING,
                        name=canonical_replacement,
                    ),
                )
            ),
            columns=[
                Column(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_STRING,
                        name=canonical_replacement,
                    )
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)

        assert response.column_values == [
            TraceItemColumnValues(
                attribute_name=canonical_replacement,
                results=[
                    AttributeValue(val_str="sentaur"),
                ],
            ),
        ]

    def test_multiply_attribute_aggregation(self) -> None:
        """
        Tests avg(game_size * game_size_unit_mult) using AttributeKeyExpression formulas.
        * Write spans with game_size (double) and game_size_unit_mult (int) attributes.
        * First batch: game_size = 1 to 10, game_size_unit_mult = 10^9 (GB)
        * Second batch: game_size = 500 to 850, game_size_unit_mult = 10^6 (MB)
        * Query for avg(game_size * game_size_unit_mult) and verify the result.
        """
        items_storage = get_writable_storage(StorageKey("eap_items"))

        data_points_gb = list(range(1, 10 + 1))
        data_points_mb = list(range(500, 850 + 1))

        # Store spans with game_size (double) and game_size_unit_mult (int)
        gb_messages = [
            gen_item_message(
                BASE_TIME,
                attributes={
                    "game_size": AnyValue(double_value=float(val)),
                    "game_size_unit_mult": AnyValue(int_value=10**9),
                },
            )
            for val in data_points_gb
        ]
        mb_messages = [
            gen_item_message(
                BASE_TIME,
                attributes={
                    "game_size": AnyValue(double_value=float(val)),
                    "game_size_unit_mult": AnyValue(int_value=10**6),
                },
            )
            for val in data_points_mb
        ]
        write_raw_unprocessed_events(items_storage, gb_messages + mb_messages)

        # Calculate expected average of (game_size * game_size_unit_mult)
        all_products = [val * 10**9 for val in data_points_gb] + [
            val * 10**6 for val in data_points_mb
        ]
        expected_avg = sum(all_products) / len(all_products)

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        expression=AttributeKeyExpression(
                            formula=AttributeKeyExpression.Formula(
                                op=AttributeKeyExpression.OP_MULT,
                                left=AttributeKeyExpression(
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE,
                                        name="game_size",
                                    ),
                                ),
                                right=AttributeKeyExpression(
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_INT,
                                        name="game_size_unit_mult",
                                    ),
                                ),
                            )
                        ),
                        label="avg(game_size * game_size_unit_mult)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)

        assert len(response.column_values) == 1
        res = response.column_values[0]
        assert res.attribute_name == "avg(game_size * game_size_unit_mult)"
        assert len(res.results) == 1
        assert isclose(res.results[0].val_double, expected_avg)

    def test_literal_in_attribute_aggregation(self) -> None:
        """
        Tests p99((ingested_at_ms / 1000) - received_at_seconds) using an AttributeKeyExpression
        literal to convert from milliseconds to seconds.
        """
        items_storage = get_writable_storage(StorageKey("eap_items"))

        base_seconds = 1_700_000_000.0
        deltas = list(range(1, 100 + 1))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(
                    BASE_TIME,
                    attributes={
                        "received_at_seconds": AnyValue(double_value=base_seconds),
                        "ingested_at_ms": AnyValue(double_value=(base_seconds + delta) * 1000.0),
                    },
                )
                for delta in deltas
            ],
        )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    label="p99((ingested_at_ms / 1000) - received_at_seconds)",
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_P99,
                        expression=AttributeKeyExpression(
                            formula=AttributeKeyExpression.Formula(
                                op=AttributeKeyExpression.OP_SUB,
                                left=AttributeKeyExpression(
                                    formula=AttributeKeyExpression.Formula(
                                        op=AttributeKeyExpression.OP_DIV,
                                        left=AttributeKeyExpression(
                                            key=AttributeKey(
                                                type=AttributeKey.TYPE_DOUBLE, name="ingested_at_ms"
                                            )
                                        ),
                                        right=AttributeKeyExpression(
                                            literal=Literal(val_double=1000.0)
                                        ),
                                    )
                                ),
                                right=AttributeKeyExpression(
                                    key=AttributeKey(
                                        type=AttributeKey.TYPE_DOUBLE, name="received_at_seconds"
                                    )
                                ),
                            )
                        ),
                        label="p99((ingested_at_ms / 1000) - received_at_seconds)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)

        assert len(response.column_values) == 1
        res = response.column_values[0]
        assert len(res.results) == 1
        # p99 of 1 to 100 seconds
        assert isclose(res.results[0].val_double, 99.01)

    def test_bare_literal_in_attribute_aggregation(self) -> None:
        """
        Tests avg(5.0), an expression made up of only a literal
        """
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [gen_item_message(BASE_TIME)],
        )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    label="avg(5.0)",
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        expression=AttributeKeyExpression(literal=Literal(val_double=5.0)),
                        label="avg(5.0)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)

        assert len(response.column_values) == 1
        res = response.column_values[0]
        assert len(res.results) == 1
        assert isclose(res.results[0].val_double, 5.0)


def _str_array(*values: str) -> AnyValue:
    return AnyValue(array_value=ArrayValue(values=[AnyValue(string_value=v) for v in values]))


def _int_array(*values: int) -> AnyValue:
    return AnyValue(array_value=ArrayValue(values=[AnyValue(int_value=v) for v in values]))


def _double_array(*values: float) -> AnyValue:
    return AnyValue(array_value=ArrayValue(values=[AnyValue(double_value=v) for v in values]))


def _bool_array(*values: bool) -> AnyValue:
    return AnyValue(array_value=ArrayValue(values=[AnyValue(bool_value=v) for v in values]))


class TestArrayWildcardSearch(BaseApiTest):
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_like_filter_on_array_attribute(self) -> None:
        """Wildcard search on array attributes using LIKE returns matching items."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(
                    span_ts, attributes={"tags": _str_array("auth-error", "timeout", "retry")}
                ),
                gen_item_message(span_ts, attributes={"tags": _str_array("success", "cached")}),
                gen_item_message(
                    span_ts, attributes={"tags": _str_array("auth-failure", "network-error")}
                ),
            ],
        )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_ARRAY,
                        name="tags",
                    ),
                    op=ComparisonFilter.OP_LIKE,
                    value=AttributeValue(val_str="%error%"),
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        # Only the two items with "error" in one of their tags should match
        assert len(response.column_values[0].results) == 2

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_not_like_filter_on_array_attribute(self) -> None:
        """NOT_LIKE on array attributes excludes items where any element matches."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(span_ts, attributes={"tags": _str_array("auth-error", "timeout")}),
                gen_item_message(span_ts, attributes={"tags": _str_array("success", "cached")}),
                gen_item_message(span_ts, attributes={"tags": _str_array("network-error")}),
            ],
        )

        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_ARRAY,
                        name="tags",
                    ),
                    op=ComparisonFilter.OP_NOT_LIKE,
                    value=AttributeValue(val_str="%error%"),
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        # Only the item with ["success", "cached"] should match (no "error" elements)
        assert len(response.column_values[0].results) == 1

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_trace_item_table_array_op_equals_includes_string_ignore_case(self) -> None:
        """OP_EQUALS with ignore_case matches a string in a TYPE_ARRAY (element-wise)."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(span_ts, attributes={"tags": _str_array("ERROR", "other")}),
                gen_item_message(
                    span_ts, attributes={"tags": _str_array("success", "cached", "http-error")}
                ),
                gen_item_message(span_ts, attributes={"tags": _str_array("Error", "timeout")}),
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_ARRAY,
                        name="tags",
                    ),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_str="error"),
                    ignore_case=True,
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags")),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert len(response.column_values[0].results) == 2
        by_name = {cv.attribute_name: cv for cv in response.column_values}
        for row in by_name["tags"].results:
            vals = [e.val_str for e in row.val_array.values if e.WhichOneof("value") == "val_str"]
            assert "error" in [val.lower() for val in vals]

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_trace_item_table_array_op_equals_includes_int(self) -> None:
        """OP_EQUALS on TYPE_ARRAY with val_int=45 returns rows where some element is 45."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(span_ts, attributes={"frame_linenos": _int_array(1, 45, 200)}),
                gen_item_message(span_ts, attributes={"frame_linenos": _int_array(10, 20)}),
                gen_item_message(span_ts, attributes={"frame_linenos": _int_array(45, 99)}),
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_ARRAY,
                        name="frame_linenos",
                    ),
                    op=ComparisonFilter.OP_EQUALS,
                    value=AttributeValue(val_int=45),
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="frame_linenos")),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        assert len(response.column_values[0].results) == 2
        by_name = {cv.attribute_name: cv for cv in response.column_values}
        assert by_name["frame_linenos"].results[0].WhichOneof("value") == "val_array"
        for row in by_name["frame_linenos"].results:
            int_vals = [
                e.val_int for e in row.val_array.values if e.WhichOneof("value") == "val_int"
            ]
            assert 45 in int_vals

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    @pytest.mark.parametrize(
        "attr_name,match_attrs,no_match_attrs,filter_value,check_row",
        [
            pytest.param(
                "arr_eq_flt",
                {"arr_eq_flt": _double_array(0.0, 1.5, 2.0)},
                {"arr_eq_flt": _double_array(0.1, 0.2)},
                AttributeValue(val_float=1.5),
                lambda row: (
                    any(
                        isclose(e.val_double, 1.5)
                        for e in row.val_array.values
                        if e.WhichOneof("value") == "val_double"
                    )
                    or any(
                        isclose(e.val_float, 1.5)
                        for e in row.val_array.values
                        if e.WhichOneof("value") == "val_float"
                    )
                ),
                id="val_float",
            ),
            pytest.param(
                "arr_eq_dbl",
                {"arr_eq_dbl": _double_array(9.9, 1.0)},
                {"arr_eq_dbl": _double_array(0.0, 0.0)},
                AttributeValue(val_double=9.9),
                lambda row: any(
                    e.WhichOneof("value") == "val_double" and e.val_double == 9.9
                    for e in row.val_array.values
                ),
                id="val_double",
            ),
            pytest.param(
                "arr_eq_bool",
                {"arr_eq_bool": _bool_array(False, True)},
                {"arr_eq_bool": _bool_array(False, False)},
                AttributeValue(val_bool=True),
                lambda row: any(
                    e.WhichOneof("value") == "val_bool" and e.val_bool is True
                    for e in row.val_array.values
                ),
                id="val_bool",
            ),
        ],
    )
    def test_trace_item_table_array_op_equals_all_scalar_rhs_types(
        self,
        attr_name: str,
        match_attrs: dict[str, AnyValue],
        no_match_attrs: dict[str, AnyValue],
        filter_value: AttributeValue,
        check_row: Any,
    ) -> None:
        """OP_EQUALS on TYPE_ARRAY: each scalar AttributeValue type matches a stored element"""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(span_ts, attributes=match_attrs),
                gen_item_message(span_ts, attributes=no_match_attrs),
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_ARRAY,
                        name=attr_name,
                    ),
                    op=ComparisonFilter.OP_EQUALS,
                    value=filter_value,
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name=attr_name)),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        by_name = {cv.attribute_name: cv for cv in response.column_values}
        assert len(by_name[attr_name].results) == 1
        assert check_row(by_name[attr_name].results[0])


class TestTraceItemTableArrayColumn(BaseApiTest):
    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_select_array_column_returns_val_array(self) -> None:
        """TYPE_ARRAY columns are returned as val_array on TraceItemTable."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(
                    span_ts,
                    attributes={
                        "tags": _str_array("alpha", "beta"),
                        "cols": AnyValue(
                            array_value=ArrayValue(values=[AnyValue(int_value=v) for v in [1, 3]])
                        ),
                        "resource.process.command_args": AnyValue(
                            array_value=ArrayValue(
                                values=[
                                    AnyValue(string_value="node"),
                                    AnyValue(string_value="--enable-source-maps"),
                                ]
                            )
                        ),
                    },
                ),
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="cols")),
                Column(
                    key=AttributeKey(
                        type=AttributeKey.TYPE_ARRAY, name="resource.process.command_args"
                    )
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        by_name = {cv.attribute_name: cv for cv in response.column_values}
        assert by_name["tags"].results[0].WhichOneof("value") == "val_array"
        assert [e.val_str for e in by_name["tags"].results[0].val_array.values] == [
            "alpha",
            "beta",
        ]
        assert by_name["cols"].results[0].WhichOneof("value") == "val_array"
        assert [e.val_int for e in by_name["cols"].results[0].val_array.values] == [1, 3]
        assert (
            by_name["resource.process.command_args"].results[0].WhichOneof("value") == "val_array"
        )
        assert [
            e.val_str for e in by_name["resource.process.command_args"].results[0].val_array.values
        ] == ["node", "--enable-source-maps"]

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_select_array_column_reads_typed_columns(self) -> None:
        """A homogeneous array attribute decodes to a val_array read from the typed
        attributes_array_* columns. Element-typed keys read one column; the deprecated
        untyped TYPE_ARRAY reads all four and merges."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,  # type: ignore
            [
                gen_item_message(
                    span_ts,
                    attributes={"tags": _str_array("alpha", "beta"), "cols": _int_array(1, 3)},
                ),
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1, 2, 3],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY_STRING, name="tags")),
                Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY_INT, name="cols")),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        by_name = {cv.attribute_name: cv for cv in response.column_values}
        assert by_name["tags"].results[0].WhichOneof("value") == "val_array"
        assert [e.val_str for e in by_name["tags"].results[0].val_array.values] == ["alpha", "beta"]
        assert by_name["cols"].results[0].WhichOneof("value") == "val_array"
        assert [e.val_int for e in by_name["cols"].results[0].val_array.values] == [1, 3]

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_collect_unique_aggregation_returns_val_array(self) -> None:
        """FUNCTION_COLLECT_UNIQUE gathers each group's distinct scalar values into a
        val_array, unlike every other aggregation, which reduces a group to a number."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(
                    span_ts,
                    attributes={
                        "color": AnyValue(string_value=color),
                        "location": AnyValue(string_value=location),
                        "tags": _str_array(*tags),
                    },
                )
                for color, location, tags in (
                    ("red", "mobile", ("alpha", "beta")),
                    ("red", "backend", ("beta", "gamma")),
                    ("blue", "frontend", ("alpha",)),
                )
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color")),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_COLLECT_UNIQUE,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"),
                        label="collect_unique(location)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
                Column(
                    aggregation=AttributeAggregation(
                        aggregate=Function.FUNCTION_UNIQ,
                        key=AttributeKey(type=AttributeKey.TYPE_ARRAY_STRING, name="tags"),
                        label="uniq(tags)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                ),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="color")],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color"))
                )
            ],
            limit=10,
        )
        response = EndpointTraceItemTable().execute(message)
        by_name = {cv.attribute_name: cv for cv in response.column_values}
        assert [v.val_str for v in by_name["color"].results] == ["blue", "red"]

        collected = by_name["collect_unique(location)"].results
        assert [v.WhichOneof("value") for v in collected] == ["val_array", "val_array"]

        # groupArray gives no ordering guarantee for the elements within a group.
        assert [sorted(e.val_str for e in v.val_array.values) for v in collected] == [
            ["frontend"],
            ["backend", "mobile"],
        ]

        # blue: {alpha}; red: {alpha, beta} | {beta, gamma} = {alpha, beta, gamma}
        assert [v.val_double for v in by_name["uniq(tags)"].results] == [1, 3]

    @pytest.mark.clickhouse_db
    @pytest.mark.redis_db
    def test_conditional_collect_unique_filters_by_another_column(self) -> None:
        """FUNCTION_COLLECT_UNIQUE as a conditional aggregation collects each group's
        distinct values of one column, restricted to rows matching a filter on a
        different column (e.g. all unique locations where color is red)."""
        span_ts = BASE_TIME - timedelta(minutes=1)
        items_storage = get_writable_storage(StorageKey("eap_items"))
        write_raw_unprocessed_events(
            items_storage,
            [
                gen_item_message(
                    span_ts,
                    attributes={
                        "color": AnyValue(string_value=color),
                        "location": AnyValue(string_value=location),
                    },
                )
                for color, location in (
                    ("red", "mobile"),
                    ("red", "backend"),
                    ("red", "mobile"),  # duplicate, collapsed by collect_unique
                    ("red", "desktop"),
                    ("red", "tablet"),
                    ("red", "desktop"),  # duplicate, collapsed by collect_unique
                    ("blue", "frontend"),  # excluded by the color=red filter
                )
            ],
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_COLLECT_UNIQUE,
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="location"),
                        label="collect_unique(location) where color=red",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                        filter=TraceItemFilter(
                            comparison_filter=ComparisonFilter(
                                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="color"),
                                op=ComparisonFilter.OP_EQUALS,
                                value=AttributeValue(val_str="red"),
                            )
                        ),
                    ),
                ),
            ],
        )
        response = EndpointTraceItemTable().execute(message)
        by_name = {cv.attribute_name: cv for cv in response.column_values}

        collected = by_name["collect_unique(location) where color=red"].results

        assert collected
        assert collected[0].WhichOneof("value") == "val_array"

        returned = sorted(e.val_str for e in collected[0].val_array.values)
        assert returned == ["backend", "desktop", "mobile", "tablet"]


class TestArrayOperationsRejected:
    """Array attributes support select + filter (and uniq, for crash-free rate), but not
    group_by / order_by / other aggregations."""

    def test_group_by_array_raises(self) -> None:
        request = TraceItemTableRequest(
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.name"))],
            group_by=[AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags")],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="group_by is not supported on array attributes",
        ):
            _validate_select_and_groupby(request)

    def test_order_by_array_raises(self) -> None:
        request = TraceItemTableRequest(
            columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags"))],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags"))
                )
            ],
        )
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="order_by is not supported on array attributes",
        ):
            _validate_order_by(request)

    def test_non_uniq_aggregation_on_array_raises(self) -> None:
        # Only uniq is supported on arrays; other aggregations are rejected.
        with pytest.raises(
            BadSnubaRPCRequestException,
            match="not supported for array attribute",
        ):
            aggregation_to_expression(
                AttributeConditionalAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags"),
                    label="count(tags)",
                ),
                attribute_key_to_expression_for(TraceItemType.TRACE_ITEM_TYPE_SPAN),
            )


class TestUtils:
    def test_apply_labels_to_columns_backward_compat(self) -> None:
        message = TraceItemTableRequest(
            columns=[
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="custom_measurement"),
                        label="avg(custom_measurement)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_FLOAT, name="custom_measurement"),
                        label="avg(custom_measurement_2)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                    label=None,  # type: ignore[arg-type]
                ),
            ],
            order_by=[],
            limit=5,
        )
        _apply_labels_to_columns(message)
        assert message.columns[0].label == "avg(custom_measurement)"
        assert message.columns[1].label == "avg(custom_measurement_2)"

    def test_apply_labels_to_columns(self) -> None:
        message = TraceItemTableRequest(
            columns=[
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="custom_measurement"),
                        label="avg(custom_measurement)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    )
                ),
                Column(
                    conditional_aggregation=AttributeConditionalAggregation(
                        aggregate=Function.FUNCTION_AVG,
                        key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="custom_measurement"),
                        label="avg(custom_measurement_2)",
                        extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_NONE,
                    ),
                    label=None,  # type: ignore[arg-type]
                ),
            ],
            order_by=[],
            limit=5,
        )
        _apply_labels_to_columns(message)
        assert message.columns[0].label == "avg(custom_measurement)"
        assert message.columns[1].label == "avg(custom_measurement_2)"


def test_build_query_with_order_by_optimization() -> None:
    request = TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
        ),
        columns=[
            Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")),
            Column(
                aggregation=AttributeAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp"),
                )
            ),
        ],
        order_by=[
            TraceItemTableRequest.OrderBy(
                column=Column(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")
                ),
                descending=True,
            ),
        ],
    )

    wrapper = TraceItemTableRequestWrapper(request)
    wrapper.accept(AggregationToConditionalAggregationVisitor())
    request = _apply_labels_to_columns(request)

    query = build_query(request)
    assert query.get_orderby() == [
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("organization_id"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("project_id"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("item_type"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("timestamp"),
        ),
    ]


def test_build_query_with_order_by_optimization_multiple_orderby() -> None:
    request = TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
        ),
        columns=[
            Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")),
            Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="foo")),
        ],
        order_by=[
            TraceItemTableRequest.OrderBy(
                column=Column(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")
                ),
                descending=True,
            ),
            TraceItemTableRequest.OrderBy(
                column=Column(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.item_id")
                ),
                descending=True,
            ),
        ],
    )

    wrapper = TraceItemTableRequestWrapper(request)
    wrapper.accept(AggregationToConditionalAggregationVisitor())
    request = _apply_labels_to_columns(request)

    query = build_query(request)
    assert query.get_orderby() == [
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("organization_id"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("project_id"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("item_type"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("timestamp"),
        ),
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=f.cast(
                snuba_column("item_id"),
                "String",
                alias="sentry.item_id_TYPE_STRING",
            ),
        ),
    ]


def test_build_query_with_order_by_optimization_disabled_because_multiproject() -> None:
    request = TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1, 2],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
        ),
        columns=[
            Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")),
            Column(
                aggregation=AttributeAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp"),
                )
            ),
        ],
        order_by=[
            TraceItemTableRequest.OrderBy(
                column=Column(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")
                ),
                descending=True,
            ),
        ],
    )

    wrapper = TraceItemTableRequestWrapper(request)
    wrapper.accept(AggregationToConditionalAggregationVisitor())
    request = _apply_labels_to_columns(request)

    query = build_query(request)
    # The full sort-key expansion is disabled (multi-project), but ordering by
    # sentry.timestamp still targets the raw `timestamp` column rather than a CAST so
    # ClickHouse can read in primary-key order.
    assert query.get_orderby() == [
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("timestamp"),
        ),
    ]


def test_build_query_with_order_by_optimization_disabled_because_groupby() -> None:
    request = TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
        ),
        columns=[
            Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")),
            Column(
                aggregation=AttributeAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp"),
                )
            ),
        ],
        group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")],
        order_by=[
            TraceItemTableRequest.OrderBy(
                column=Column(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.timestamp")
                ),
                descending=True,
            ),
        ],
    )

    wrapper = TraceItemTableRequestWrapper(request)
    wrapper.accept(AggregationToConditionalAggregationVisitor())
    request = _apply_labels_to_columns(request)

    query = build_query(request)
    # The full sort-key expansion is disabled (group by present), but ordering by
    # sentry.timestamp still targets the raw `timestamp` column rather than a CAST so
    # ClickHouse can read in primary-key order.
    assert query.get_orderby() == [
        OrderBy(
            direction=OrderByDirection.DESC,
            expression=snuba_column("timestamp"),
        ),
    ]


def test_order_by_bug() -> None:
    start_ts = Timestamp()
    start_ts.FromDatetime(datetime.fromisoformat("2025-10-22T17:55:24Z"))
    end_ts = Timestamp()
    end_ts.FromDatetime(datetime.fromisoformat("2025-10-29T17:56:24Z"))

    message = TraceItemTableRequest(
        columns=[
            Column(
                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.release"),
                label="release",
            ),
            Column(
                conditional_aggregation=AttributeConditionalAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    extrapolation_mode=ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
                    key=AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                    label="count()",
                ),
                label="count()",
            ),
        ],
        order_by=[
            TraceItemTableRequest.OrderBy(
                column=Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name=""))
            )
        ],
    )
    error_message = re.escape(
        "Ordered by columns ['key {\\n  type: TYPE_STRING\\n}\\n'] not selected: ['count()', 'release']"
    )
    with pytest.raises(BadSnubaRPCRequestException, match=error_message):
        _validate_order_by(message)


@pytest.mark.clickhouse_db
@pytest.mark.redis_db
class TestSemverSorting:
    """ORDER BY with the SORT_SEMVER option applies the semver key so versions
    sort numerically (1.2.9 before 1.2.10) with pre-releases before their
    corresponding stable release. Without SORT_SEMVER the ordering stays
    lexicographic (there is no hardcoded per-attribute behavior).
    """

    _RELEASES = [
        "1.2.9",
        "1.2.10",
        "1.2.3",
        "1.2.3-beta.1",
        "1.2.2",
        "my-pkg@2.0.0",
        "1.2",
        "1.2.0",
        # PEP 440 dot-style dev build (Sentry's own sentry.release format) and
        # its GA release, to verify the dev build sorts before GA.
        "24.7.0.dev0+abc123",
        "24.7.0",
        # SemVer build metadata must not affect precedence: "1.2.3+build456"
        # sorts as the stable 1.2.3, not as a prerelease of 1.2.0.
        "1.2.3+build456",
    ]

    @pytest.fixture(autouse=True)
    def _setup(self, clickhouse_db: None, redis_db: None) -> None:
        for i, release in enumerate(self._RELEASES):
            write_eap_item(
                start_timestamp=BASE_TIME + timedelta(minutes=i),
                raw_attributes={"sentry.release": release, "semver_test_marker": "1"},
            )

    def _query_releases(self, descending: bool = False, semver: bool = True) -> list[str]:
        sort = (
            TraceItemTableRequest.OrderBy.SORT_SEMVER
            if semver
            else TraceItemTableRequest.OrderBy.SORT_UNSPECIFIED
        )
        message = TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                cogs_category="something",
                referrer="something",
                start_timestamp=START_TIMESTAMP,
                end_timestamp=END_TIMESTAMP,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            filter=TraceItemFilter(
                exists_filter=ExistsFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="semver_test_marker")
                )
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.release"))
            ],
            order_by=[
                TraceItemTableRequest.OrderBy(
                    column=Column(
                        key=AttributeKey(type=AttributeKey.TYPE_STRING, name="sentry.release")
                    ),
                    descending=descending,
                    sort=sort,
                )
            ],
            limit=len(self._RELEASES) + 10,
        )
        response = EndpointTraceItemTable().execute(message)
        return [v.val_str for v in response.column_values[0].results]

    def test_numeric_ordering(self) -> None:
        releases = self._query_releases()
        assert releases.index("1.2.9") < releases.index("1.2.10"), (
            "1.2.9 must sort before 1.2.10 (numeric, not lexicographic)"
        )

    def test_default_sort_is_lexicographic(self) -> None:
        # Without SORT_SEMVER there is no semver behavior (no hardcoded
        # attributes), so plain lexicographic order applies: "1.2.10" < "1.2.9".
        releases = self._query_releases(semver=False)
        assert releases.index("1.2.10") < releases.index("1.2.9"), (
            "without SORT_SEMVER, ordering is lexicographic"
        )

    def test_prerelease_before_stable(self) -> None:
        releases = self._query_releases()
        assert releases.index("1.2.3-beta.1") < releases.index("1.2.3"), (
            "prerelease 1.2.3-beta.1 must sort before stable 1.2.3"
        )

    def test_dot_dev_prerelease_before_stable(self) -> None:
        releases = self._query_releases()
        assert releases.index("24.7.0.dev0+abc123") < releases.index("24.7.0"), (
            "PEP 440 dot-style dev build must sort before its GA release"
        )

    def test_prerelease_of_newer_after_older_stable(self) -> None:
        releases = self._query_releases()
        assert releases.index("1.2.3-beta.1") > releases.index("1.2.2"), (
            "prerelease 1.2.3-beta.1 must sort after older stable 1.2.2"
        )

    def test_package_prefix_stripped(self) -> None:
        releases = self._query_releases()
        assert releases.index("my-pkg@2.0.0") > releases.index("1.2.10"), (
            "my-pkg@2.0.0 should sort as version 2.0.0 (after 1.x)"
        )

    def test_build_metadata_ignored(self) -> None:
        # Build metadata does not affect precedence: "1.2.3+build456" must sort
        # as stable 1.2.3 (after 1.2.2 and after the 1.2.3-beta.1 prerelease),
        # not as a prerelease of 1.2.0 (which would land before 1.2.2).
        releases = self._query_releases()
        assert releases.index("1.2.3+build456") > releases.index("1.2.2"), (
            "1.2.3+build456 must sort as 1.2.3 (stable), after 1.2.2"
        )
        assert releases.index("1.2.3+build456") > releases.index("1.2.3-beta.1"), (
            "build metadata is not a prerelease: 1.2.3+build456 sorts after 1.2.3-beta.1"
        )

    def test_length_normalisation(self) -> None:
        releases = self._query_releases()
        idx_12 = releases.index("1.2")
        idx_120 = releases.index("1.2.0")
        # Both normalise to [1,2,0,0], so they are adjacent.  The raw-string
        # tiebreaker then breaks the tie deterministically: "1.2" < "1.2.0".
        assert idx_12 < idx_120, (
            "1.2 and 1.2.0 normalise equally and must be adjacent, with '1.2' "
            "first via the raw-string tiebreaker"
        )

    def test_desc_is_reverse_of_asc(self) -> None:
        # The raw-string tiebreaker in semver_sort_key gives distinct release
        # strings a deterministic total order (e.g. "1.2" < "1.2.0"), so DESC is
        # the exact reverse of ASC even for versions that share the same numeric
        # key.
        asc = self._query_releases(descending=False)
        desc = self._query_releases(descending=True)
        assert asc == list(reversed(desc))


def test_convert_results_empty_typed_array_is_null() -> None:
    """An absent/empty element-typed array reads as an empty native list; convert_results
    surfaces it as NULL (like a missing scalar), not an empty val_array. A populated array
    still decodes to a val_array."""
    request = TraceItemTableRequest(
        columns=[
            Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY_STRING, name="tags"), label="tags")
        ]
    )
    result = convert_results(request, [{"tags": []}, {"tags": ["a", "b"]}])
    (tags,) = result
    assert tags.attribute_name == "tags"
    assert tags.results[0].is_null is True
    assert [e.val_str for e in tags.results[1].val_array.values] == ["a", "b"]


def _limit_by_request(
    limit_by: TraceItemTableRequest.LimitBy,
    limit: int = 0,
    downsampled_storage_config: DownsampledStorageConfig | None = None,
) -> TraceItemTableRequest:
    """Builds a project_id/transaction/count() request grouped by project and
    transaction, with the given limit_by attached."""
    return TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1, 2, 3],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            downsampled_storage_config=downsampled_storage_config
            or DownsampledStorageConfig(mode=DownsampledStorageConfig.MODE_NORMAL),
        ),
        columns=[
            Column(
                key=AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                label="project_id",
            ),
            Column(
                key=AttributeKey(type=AttributeKey.TYPE_STRING, name="transaction"),
                label="transaction",
            ),
            Column(
                aggregation=AttributeAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    key=AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                    label="count()",
                ),
                label="count()",
            ),
        ],
        group_by=[
            AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
            AttributeKey(type=AttributeKey.TYPE_STRING, name="transaction"),
        ],
        limit=limit,
        limit_by=limit_by,
    )


_LimitByColumn = TraceItemTableRequest.LimitBy.Column


def _project_id_limit_by_column() -> "TraceItemTableRequest.LimitBy.Column":
    return _LimitByColumn(key=AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"))


def test_build_query_with_limit_by() -> None:
    """A `limit_by` on a column key produces a `LIMIT n BY ...` clause using that
    column's expression."""
    request = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_project_id_limit_by_column()], limit=10)
    )

    wrapper = TraceItemTableRequestWrapper(request)
    wrapper.accept(AggregationToConditionalAggregationVisitor())
    request = _apply_labels_to_columns(request)

    query = build_query(request)
    limitby = query.get_limitby()
    # the alias is stripped so LIMIT BY emits the bare expression
    assert limitby == LimitBy(
        limit=10,
        columns=[
            attribute_key_to_expression(
                AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ).transform(lambda e: replace(e, alias=None))
        ],
    )


def test_build_query_limit_by_label_reference() -> None:
    """A `limit_by` referencing a selected column by label resolves to the expression
    selected under that label."""
    request = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_LimitByColumn(label="project_id")], limit=10)
    )

    wrapper = TraceItemTableRequestWrapper(request)
    wrapper.accept(AggregationToConditionalAggregationVisitor())
    request = _apply_labels_to_columns(request)

    query = build_query(request)
    limitby = query.get_limitby()
    assert limitby == LimitBy(
        limit=10,
        columns=[
            attribute_key_to_expression(
                AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ).transform(lambda e: replace(e, alias=None))
        ],
    )


def test_build_query_limit_by_virtual_column_has_no_alias() -> None:
    """A `limit_by` on a virtual column must not leak an alias into the LIMIT BY clause:
    `_apply_virtual_columns` re-aliases the expression, so build_query must strip it (an
    aliased `expr AS alias` in LIMIT BY is invalid unless declared in the SELECT)."""
    request = TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
        ),
        columns=[
            Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="foo"), label="foo"),
        ],
        virtual_column_contexts=[
            VirtualColumnContext(
                from_column_name="sentry.project_id",
                to_column_name="project_name",
                value_map={"1": "sentry"},
            )
        ],
        limit_by=TraceItemTableRequest.LimitBy(
            columns=[
                _LimitByColumn(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="project_name"))
            ],
            limit=5,
        ),
    )
    request = _apply_labels_to_columns(request)
    query = build_query(request)
    limitby = query.get_limitby()
    assert limitby is not None
    # every node in the LIMIT BY expression must be alias-free
    aliases: list[str | None] = []

    def _collect_alias(e: Expression) -> Expression:
        aliases.append(e.alias)
        return e

    for column in limitby.columns:
        column.transform(_collect_alias)
    assert all(alias is None for alias in aliases)


@pytest.mark.parametrize(
    "op, value",
    [
        (ComparisonFilter.OP_EQUALS, "Unknown"),
        (ComparisonFilter.OP_NOT_EQUALS, "Unknown"),
        (ComparisonFilter.OP_LIKE, "%low%"),
    ],
)
def test_build_query_virtual_column_ignores_to_column_aliases(
    op: ComparisonFilter.Op.ValueType, value: str
) -> None:
    """A virtual column replaces every read of its name, even when sentry-conventions
    gives that name aliases (e.g. `device.class` <-> `sentry.device.class`). The query
    must match the one built when `to_column_name` has no aliases; otherwise the alias
    operands of the coalesced read leak raw values and NULLs past the value map."""
    request = _apply_labels_to_columns(
        TraceItemTableRequest(
            meta=RequestMeta(
                project_ids=[1],
                organization_id=1,
                trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            ),
            columns=[
                Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class")),
            ],
            group_by=[AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class")],
            filter=TraceItemFilter(
                comparison_filter=ComparisonFilter(
                    key=AttributeKey(type=AttributeKey.TYPE_STRING, name="device.class"),
                    op=op,
                    value=AttributeValue(val_str=value),
                )
            ),
            virtual_column_contexts=[
                VirtualColumnContext(
                    from_column_name="sentry.device.class",
                    to_column_name="device.class",
                    value_map={"": "Unknown", "1": "low"},
                    default_value="Unknown",
                ),
            ],
        )
    )

    from_column_aliases = {"sentry.device.class": ["device.class"]}
    with patch.dict(ATTRIBUTES_TO_COALESCE, from_column_aliases, clear=True):
        expected = build_query(request)
    with patch.dict(
        ATTRIBUTES_TO_COALESCE,
        {**from_column_aliases, "device.class": ["sentry.device.class"]},
        clear=True,
    ):
        query = build_query(request)

    assert query.get_selected_columns() == expected.get_selected_columns()
    assert query.get_condition() == expected.get_condition()
    assert query.get_groupby() == expected.get_groupby()


def test_build_query_without_limit_by() -> None:
    """Requests that do not set `limit_by` produce a query with no LIMIT BY clause."""
    request = TraceItemTableRequest(
        meta=RequestMeta(
            project_ids=[1],
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
        ),
        columns=[Column(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="foo"))],
    )
    request = _apply_labels_to_columns(request)
    query = build_query(request)
    assert query.get_limitby() is None


def test_validate_limit_by_with_top_level_limit_allowed() -> None:
    """The top-level `limit` may be combined with `limit_by`: it caps the overall result
    while limit_by bounds rows per group."""
    message = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_project_id_limit_by_column()], limit=5), limit=10
    )
    message = _apply_labels_to_columns(message)
    _validate_limit_by(message)  # does not raise


def test_validate_limit_by_rejected_with_flextime() -> None:
    """limit_by cannot be combined with flextime routing (flextime paginates on the
    top-level limit, which limit_by forces to 0)."""
    message = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_project_id_limit_by_column()], limit=5),
        downsampled_storage_config=DownsampledStorageConfig(
            mode=DownsampledStorageConfig.MODE_HIGHEST_ACCURACY_FLEXTIME
        ),
    )
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="flextime"):
        _validate_limit_by(message)


def test_validate_limit_by_rejects_array_key() -> None:
    """limit_by cannot be an array attribute (arrays expand into typed sub-columns and
    can't be grouped on), whether passed as a key or referenced by label."""
    array_column = Column(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags"), label="tags")

    direct = _limit_by_request(
        TraceItemTableRequest.LimitBy(
            columns=[_LimitByColumn(key=AttributeKey(type=AttributeKey.TYPE_ARRAY, name="tags"))],
            limit=5,
        )
    )
    direct = _apply_labels_to_columns(direct)
    with pytest.raises(BadSnubaRPCRequestException, match="array attributes"):
        _validate_limit_by(direct)

    alias = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_LimitByColumn(label="tags")], limit=5)
    )
    alias.columns.append(array_column)
    alias = _apply_labels_to_columns(alias)
    with pytest.raises(BadSnubaRPCRequestException, match="array attributes"):
        _validate_limit_by(alias)


def test_validate_limit_by_key_not_in_group_by() -> None:
    """In an aggregation query, a key-based limit_by must be one of the group_by columns
    (ClickHouse applies LIMIT BY after GROUP BY)."""
    message = _limit_by_request(
        TraceItemTableRequest.LimitBy(
            columns=[
                _LimitByColumn(key=AttributeKey(type=AttributeKey.TYPE_STRING, name="release"))
            ],
            limit=5,
        )
    )
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="must be in group_by"):
        _validate_limit_by(message)


def test_validate_limit_by_formula_label_in_aggregation_rejected() -> None:
    """In an aggregation query a formula-referencing limit_by is rejected: a formula is
    not a group_by column, so ClickHouse could not LIMIT BY it post-aggregation."""
    formula_column = Column(
        formula=Column.BinaryFormula(
            op=Column.BinaryFormula.OP_DIVIDE,
            left=Column(key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="a")),
            right=Column(key=AttributeKey(type=AttributeKey.TYPE_DOUBLE, name="b")),
        ),
        label="ratio",
    )
    message = TraceItemTableRequest(
        meta=RequestMeta(project_ids=[1], trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN),
        columns=[
            Column(
                key=AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                label="project_id",
            ),
            formula_column,
            Column(
                aggregation=AttributeAggregation(
                    aggregate=Function.FUNCTION_COUNT,
                    key=AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id"),
                    label="count()",
                ),
                label="count()",
            ),
        ],
        group_by=[AttributeKey(type=AttributeKey.TYPE_INT, name="sentry.project_id")],
        limit_by=TraceItemTableRequest.LimitBy(columns=[_LimitByColumn(label="ratio")], limit=5),
    )
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="must be in group_by"):
        _validate_limit_by(message)


def test_validate_limit_by_label_to_aggregate_rejected() -> None:
    """A `limit_by` label pointing at a selected aggregate is rejected (the aggregate
    lives on the resolved column, and ClickHouse cannot LIMIT BY it)."""
    message = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_LimitByColumn(label="count()")], limit=5)
    )
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="does not support aggregations"):
        _validate_limit_by(message)


def test_validate_limit_by_label_not_selected() -> None:
    """A `limit_by` label must reference a selected column."""
    message = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_LimitByColumn(label="not_a_column")], limit=5)
    )
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="is not a selected column"):
        _validate_limit_by(message)


def test_validate_limit_by_empty_column() -> None:
    """A `limit_by` column must set either a key or a label."""
    message = _limit_by_request(TraceItemTableRequest.LimitBy(columns=[_LimitByColumn()], limit=5))
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="must specify a key or a label"):
        _validate_limit_by(message)


def test_validate_limit_by_zero_limit() -> None:
    """A `limit_by` with columns set but a non-positive limit is rejected."""
    message = _limit_by_request(
        TraceItemTableRequest.LimitBy(columns=[_project_id_limit_by_column()], limit=0)
    )
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="greater than 0"):
        _validate_limit_by(message)


def test_validate_limit_by_no_columns() -> None:
    """A `limit_by` with a limit but no columns is rejected."""
    message = _limit_by_request(TraceItemTableRequest.LimitBy(columns=[], limit=5))
    message = _apply_labels_to_columns(message)
    with pytest.raises(BadSnubaRPCRequestException, match="at least one column"):
        _validate_limit_by(message)
