import pytest
from sentry_protos.snuba.v1.request_common_pb2 import (
    RequestMeta,
    TraceItemFilterWithType,
    TraceItemType,
)

from snuba.web.rpc.common.cross_item_queries import has_cross_item_trace_filter

SPAN = TraceItemType.TRACE_ITEM_TYPE_SPAN
LOG = TraceItemType.TRACE_ITEM_TYPE_LOG


@pytest.mark.parametrize(
    "meta_item_type, filter_item_types, expected",
    [
        pytest.param(SPAN, [], False, id="no trace filters"),
        pytest.param(SPAN, [SPAN], False, id="filter matches meta"),
        pytest.param(SPAN, [SPAN, SPAN], False, id="all filters match meta"),
        pytest.param(SPAN, [LOG], True, id="filter differs from meta"),
        pytest.param(SPAN, [SPAN, LOG], True, id="one filter differs from meta"),
    ],
)
def test_has_cross_item_trace_filter(
    meta_item_type: TraceItemType.ValueType,
    filter_item_types: list[TraceItemType.ValueType],
    expected: bool,
) -> None:
    meta = RequestMeta(trace_item_type=meta_item_type)
    trace_filters = [TraceItemFilterWithType(item_type=t) for t in filter_item_types]
    assert has_cross_item_trace_filter(meta, trace_filters) is expected
