"""
Aggregations over pre-aggregated OTLP histogram rows.

Experimental: only used while early adopters validate OTLP histograms end to end, behind
the Sentry and Relay flags (EXP-1484). Revisit or remove this module when that's done.

An aggregation reads them when its filter reads `sentry.metric_type` and lets `histogram`, a
type only OTLP histograms have, through. Every other request produces the same SQL as before.

Relay stores an OTLP histogram data point as one trace metric row that holds the bucket
bounds and the bucket counts as parallel arrays, the point's count, sum, min and max, plus one
`exemplar` row per exemplar. Each bucket is spread over `histogram_points_per_bucket` evenly
spaced points inside the row and the percentiles run over those points with -ArrayIf
combinators, so the generated SQL stays small. Count adds up the bucket counts. Sum reads the
point's sum, so it reads no arrays. A row without buckets is one point at `sentry.value`.
"""

import re
from collections.abc import Callable, Iterator

from google.protobuf.message import Message as ProtobufMessage
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import TraceItemTableRequest
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeAggregation,
    AttributeKey,
    ExtrapolationMode,
    Function,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    AndFilter,
    ComparisonFilter,
    TraceItemFilter,
)

from snuba.query.dsl import CurriedFunctions as cf
from snuba.query.dsl import Functions as f
from snuba.query.dsl import if_cond, literal
from snuba.query.expressions import Argument, Expression, FunctionCall, Lambda
from snuba.state.sentry_options import get_option
from snuba.web.rpc.common.common import get_field_existence_expression
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException

HISTOGRAM_METRIC_TYPE = "histogram"
# COGS app feature of queries with histogram aggregations, split out from trace_metrics
HISTOGRAM_APP_FEATURE = "trace_metrics_histogram"

_METRIC_TYPE = AttributeKey(name="sentry.metric_type", type=AttributeKey.TYPE_STRING)
_VALUE = AttributeKey(name="sentry.value", type=AttributeKey.TYPE_DOUBLE)
_LOWERS = AttributeKey(name="sentry._internal.bucket_lowers", type=AttributeKey.TYPE_ARRAY_DOUBLE)
_UPPERS = AttributeKey(name="sentry._internal.bucket_uppers", type=AttributeKey.TYPE_ARRAY_DOUBLE)
_COUNTS = AttributeKey(name="sentry._internal.bucket_counts", type=AttributeKey.TYPE_ARRAY_INT)
_HISTOGRAM_COUNT = AttributeKey(name="sentry._internal.histogram_count", type=AttributeKey.TYPE_INT)
_HISTOGRAM_SUM = AttributeKey(name="sentry._internal.histogram_sum", type=AttributeKey.TYPE_DOUBLE)
_MIN = AttributeKey(name="sentry._internal.histogram_min", type=AttributeKey.TYPE_DOUBLE)
_MAX = AttributeKey(name="sentry._internal.histogram_max", type=AttributeKey.TYPE_DOUBLE)

# These lists are temporary for testing purposes only.
_PERCENTILES = {
    Function.FUNCTION_P50: 0.5,
    Function.FUNCTION_P75: 0.75,
    Function.FUNCTION_P90: 0.9,
    Function.FUNCTION_P95: 0.95,
    Function.FUNCTION_P99: 0.99,
}

_SUPPORTED_FUNCTIONS = {
    Function.FUNCTION_COUNT,
    Function.FUNCTION_SUM,
    Function.FUNCTION_AVG,
    Function.FUNCTION_AVERAGE,
    Function.FUNCTION_MIN,
    Function.FUNCTION_MAX,
    *_PERCENTILES,
}


def _is_histogram_type(trace_filter: TraceItemFilter) -> bool:
    # Other rows such a filter also selects are aggregated as one point at `sentry.value`, so
    # this path is the safe choice when unsure. The row path gets histogram rows wrong.
    can_pass, _ = _histogram_row_outcomes(trace_filter)
    return can_pass and _references(trace_filter, _METRIC_TYPE.name)


def _histogram_row_outcomes(trace_filter: TraceItemFilter) -> tuple[bool, bool]:
    """
    Whether a histogram row can pass the filter, and whether it can fail it. A condition on
    another attribute can do either.
    """
    match trace_filter.WhichOneof("value"):
        case "and_filter":
            outcomes = [_histogram_row_outcomes(c) for c in trace_filter.and_filter.filters]
            return all(can_pass for can_pass, _ in outcomes), any(
                can_fail for _, can_fail in outcomes
            )
        case "or_filter":
            outcomes = [_histogram_row_outcomes(c) for c in trace_filter.or_filter.filters]
            return any(can_pass for can_pass, _ in outcomes), all(
                can_fail for _, can_fail in outcomes
            )
        case "not_filter":
            # NOT applies to the AND of its filters
            can_pass, can_fail = _histogram_row_outcomes(
                TraceItemFilter(and_filter=AndFilter(filters=trace_filter.not_filter.filters))
            )
            return can_fail, can_pass
        case "exists_filter" if trace_filter.exists_filter.key.name == _METRIC_TYPE.name:
            return True, False
        case "comparison_filter" if trace_filter.comparison_filter.key.name == _METRIC_TYPE.name:
            passes = _histogram_passes(trace_filter.comparison_filter)
            if passes is not None:
                return passes, not passes
    return True, True


def _histogram_passes(comparison: ComparisonFilter) -> bool | None:
    """Whether `histogram` passes a comparison on the metric type, None for other ops."""
    flags = re.IGNORECASE if comparison.ignore_case else 0

    def equals(value: str) -> bool:
        return re.fullmatch(re.escape(value), HISTOGRAM_METRIC_TYPE, flags) is not None

    def like(pattern: str) -> bool:
        regex = "".join(
            {"%": ".*", "_": "."}.get(token, re.escape(token.removeprefix("\\")))
            for token in re.findall(r"\\.|.", pattern, re.DOTALL)
        )
        return re.fullmatch(regex, HISTOGRAM_METRIC_TYPE, flags | re.DOTALL) is not None

    value = comparison.value
    match comparison.op:
        case ComparisonFilter.OP_EQUALS:
            return equals(value.val_str)
        case ComparisonFilter.OP_NOT_EQUALS:
            return not equals(value.val_str)
        case ComparisonFilter.OP_IN:
            return any(equals(v) for v in value.val_str_array.values)
        case ComparisonFilter.OP_NOT_IN:
            return not any(equals(v) for v in value.val_str_array.values)
        case ComparisonFilter.OP_LIKE:
            return like(value.val_str)
        case ComparisonFilter.OP_NOT_LIKE:
            return not like(value.val_str)
    return None


def is_histogram_aggregation(
    aggregation: AttributeAggregation | AttributeConditionalAggregation,
) -> bool:
    return (
        isinstance(aggregation, AttributeConditionalAggregation)
        and aggregation.HasField("filter")
        and _is_histogram_type(aggregation.filter)
    )


def _has_buckets(attribute_key_to_expression: Callable[[AttributeKey], Expression]) -> FunctionCall:
    # a row whose arrays don't line up is treated as a row without buckets
    counts_length = f.length(attribute_key_to_expression(_COUNTS))
    return FunctionCall(
        "__histogram_has_buckets",
        "and",
        (
            f.notEmpty(attribute_key_to_expression(_COUNTS)),
            *(
                f.equals(counts_length, f.length(attribute_key_to_expression(key)))
                for key in (_LOWERS, _UPPERS)
            ),
        ),
    )


def _per_point(
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
    buckets: FunctionCall,
    plain: Expression,
    alias: str,
) -> FunctionCall:
    return if_cond(
        _has_buckets(attribute_key_to_expression),
        f.arrayFlatten(buckets),
        f.array(plain),
        alias=alias,
    )


def _row_count(attribute_key_to_expression: Callable[[AttributeKey], Expression]) -> FunctionCall:
    """Adds up a row's bucket counts, 1 for a row without buckets."""
    return if_cond(
        _has_buckets(attribute_key_to_expression),
        f.arraySum(attribute_key_to_expression(_COUNTS)),
        literal(1),
    )


def _row_sum(attribute_key_to_expression: Callable[[AttributeKey], Expression]) -> FunctionCall:
    """
    The point's sum. OTLP's sum is optional, and without it Relay sets `sentry.value` to the
    bucket midpoints' average, so `sentry.value` times the count estimates it. A row without
    either is one observation at `sentry.value`.
    """
    point_sum = attribute_key_to_expression(_HISTOGRAM_SUM)
    point_count = attribute_key_to_expression(_HISTOGRAM_COUNT)
    value = attribute_key_to_expression(_VALUE)
    return f.multiIf(
        get_field_existence_expression(point_sum),
        point_sum,
        get_field_existence_expression(point_count),
        f.multiply(value, point_count),
        value,
    )


def _integer_weight(weight: Expression) -> FunctionCall:
    # quantileBFloat16Weighted only takes integer weights, scaling by 1000 keeps the
    # fractional ones (a bucket's count split over its points, sampling weights below 1)
    return f.toUInt64(f.round(f.multiply(weight, 1000)))


def _point_weights(
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
    weight: Expression,
    points_per_bucket: int,
    alias: str,
) -> FunctionCall:
    """Splits each bucket's count evenly over the bucket's points."""
    point_weight = _integer_weight(
        f.divide(f.multiply(Argument(None, "bucket_count"), weight), points_per_bucket)
    )
    return _per_point(
        attribute_key_to_expression,
        f.arrayMap(
            Lambda(None, ("bucket_count",), f.arrayWithConstant(points_per_bucket, point_weight)),
            attribute_key_to_expression(_COUNTS),
        ),
        _integer_weight(weight),
        alias,
    )


def _points(
    attribute_key_to_expression: Callable[[AttributeKey], Expression], points_per_bucket: int
) -> FunctionCall:
    bucket_lower = Argument(None, "bucket_lower")
    bucket_upper = Argument(None, "bucket_upper")
    offset = f.divide(f.plus(Argument(None, "point_index"), 0.5), points_per_bucket)
    bucket_points = f.arrayMap(
        Lambda(
            None,
            ("point_index",),
            f.plus(bucket_lower, f.multiply(f.minus(bucket_upper, bucket_lower), offset)),
        ),
        f.range(points_per_bucket),
    )
    return _per_point(
        attribute_key_to_expression,
        f.arrayMap(
            Lambda(None, ("bucket_lower", "bucket_upper"), bucket_points),
            attribute_key_to_expression(_LOWERS),
            attribute_key_to_expression(_UPPERS),
        ),
        attribute_key_to_expression(_VALUE),
        f"__histogram_points_{points_per_bucket}",
    )


def _row_bound(
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
    point_bound: AttributeKey,
    bucket_bounds: AttributeKey,
    array_bound: Callable[[Expression], FunctionCall],
) -> FunctionCall:
    """The point's min or max, else the outermost bucket bound, else `sentry.value`."""
    point = attribute_key_to_expression(point_bound)
    buckets = attribute_key_to_expression(bucket_bounds)
    return f.multiIf(
        get_field_existence_expression(point),
        point,
        f.notEmpty(buckets),
        array_bound(buckets),
        attribute_key_to_expression(_VALUE),
    )


def bucket_aggregation_to_expression(
    aggregation: AttributeConditionalAggregation,
    condition: Expression,
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
    sampling_weight: Expression | None,
) -> Expression:
    if _references(aggregation.filter, _VALUE.name):
        raise BadSnubaRPCRequestException(
            "A filter on sentry.value is not supported for histogram metrics, it would apply "
            "to the mean of each histogram point"
        )
    if (
        aggregation.HasField("expression")
        or aggregation.key.name != _VALUE.name
        or aggregation.key.type not in (AttributeKey.TYPE_DOUBLE, AttributeKey.TYPE_FLOAT)
        or aggregation.aggregate not in _SUPPORTED_FUNCTIONS
    ):
        raise BadSnubaRPCRequestException(
            f"{Function.Name(aggregation.aggregate)} on "
            f"{aggregation.key.name or 'an expression'} is not supported for histogram metrics"
        )

    weight = sampling_weight if sampling_weight is not None else literal(1.0)
    row_count = f.multiply(_row_count(attribute_key_to_expression), weight)
    row_sum = f.multiply(_row_sum(attribute_key_to_expression), weight)

    alias_dict = {"alias": aggregation.label} if aggregation.label else {}
    match aggregation.aggregate:
        case Function.FUNCTION_COUNT:
            return f.round(f.sumIfOrNull(row_count, condition), **alias_dict)
        case Function.FUNCTION_SUM:
            return f.sumIfOrNull(row_sum, condition, **alias_dict)
        case Function.FUNCTION_AVG | Function.FUNCTION_AVERAGE:
            return f.divide(
                f.sumIfOrNull(row_sum, condition),
                f.sumIfOrNull(row_count, condition),
                **alias_dict,
            )
        case Function.FUNCTION_MIN:
            row_min = _row_bound(attribute_key_to_expression, _MIN, _LOWERS, f.arrayMin)
            return f.minIfOrNull(row_min, condition, **alias_dict)
        case Function.FUNCTION_MAX:
            row_max = _row_bound(attribute_key_to_expression, _MAX, _UPPERS, f.arrayMax)
            return f.maxIfOrNull(row_max, condition, **alias_dict)
    # BFloat16 keeps percentiles both fast and accurate over the bucket points:
    # - t-digest merges points across bucket boundaries, so it interpolates into empty
    #   buckets and can return values no observation had. Its result also depends on row order.
    # - exact keeps every distinct point, and every row's outer buckets end at that row's own
    #   min and max, so its memory grows with the number of rows.
    # - BFloat16 keys its state by the 16-bit value, so its memory is fixed (at most 65536
    #   keys) however many rows it reads. The cost is precision: it truncates values to 8
    #   bits of mantissa, so a result can be up to 0.78% closer to zero.
    # read once so the points and their weights line up, and keyed into the aliases so
    # percentiles built before and after the option changes don't share them
    points_per_bucket = max(1, get_option("histogram_points_per_bucket", 10))
    # the weights only depend on the extrapolation mode, so percentiles share them
    mode = ExtrapolationMode.Name(aggregation.extrapolation_mode)
    return cf.quantileBFloat16WeightedArrayIfOrNull(_PERCENTILES[aggregation.aggregate])(
        _points(attribute_key_to_expression, points_per_bucket),
        _point_weights(
            attribute_key_to_expression,
            weight,
            points_per_bucket,
            f"__histogram_weights_{mode}_{points_per_bucket}",
        ),
        condition,
        **alias_dict,
    )


def _messages(message: ProtobufMessage) -> Iterator[ProtobufMessage]:
    yield message
    for field, value in message.ListFields():
        if field.message_type is None or field.message_type.GetOptions().map_entry:
            continue
        values = value if field.label == field.LABEL_REPEATED else [value]
        for child in values:
            yield from _messages(child)


def _references(trace_filter: TraceItemFilter, attribute_name: str) -> bool:
    return any(
        isinstance(m, AttributeKey) and m.name == attribute_name for m in _messages(trace_filter)
    )


def _has_histogram_aggregation(request: TraceItemTableRequest | TimeSeriesRequest) -> bool:
    return any(
        isinstance(m, (AttributeAggregation, AttributeConditionalAggregation))
        and is_histogram_aggregation(m)
        for m in _messages(request)
    )


def histogram_app_feature(request: TraceItemTableRequest | TimeSeriesRequest) -> str | None:
    """The COGS app feature of a request with any histogram aggregation, None otherwise."""
    return HISTOGRAM_APP_FEATURE if _has_histogram_aggregation(request) else None


def reject_value_filter_with_buckets(request: TraceItemTableRequest | TimeSeriesRequest) -> None:
    """
    A histogram row's `sentry.value` is only the mean of its point, so a filter on it can't
    be combined with histogram aggregations.
    """
    if not request.HasField("filter") or not _references(request.filter, _VALUE.name):
        return
    if _has_histogram_aggregation(request):
        raise BadSnubaRPCRequestException(
            "A filter on sentry.value can't be combined with histogram metric aggregations, "
            "it would apply to the mean of each histogram point"
        )
