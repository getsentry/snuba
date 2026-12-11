"""
Aggregations over pre-aggregated OTLP histogram rows.

Experimental: only used while early adopters validate OTLP histograms end to end, behind
the Sentry and Relay flags (EXP-1484). Revisit or remove this module when that's done.

An aggregation reads them when its filter reads `sentry.metric_type` and lets `histogram`, a
type only OTLP histograms have, through. Every other request produces the same SQL as before.

Relay stores an OTLP histogram data point as one trace metric row that holds the bucket
bounds and the bucket counts as parallel arrays, the point's count, min and max, plus one
`exemplar` row per exemplar. Each bucket is spread over `histogram_points_per_bucket` evenly
spaced points inside the row and the percentiles run over those points with -ArrayIf
combinators, so the generated SQL stays small. Count adds up the bucket counts. Sum reads
`sentry.value`, which Relay sets to the point's sum, or to the bucket midpoints' estimate of
it when OTLP has no sum, so it reads no arrays. A row without buckets is one point at
`sentry.value`.

A filter on `sentry.value` applies to each of those points. Relay always writes a histogram
row's min and max, so they skip the rows where no point can pass, and aggregate the rows where
every point passes without their arrays.
"""

import re
from collections.abc import Callable, Iterator

from google.protobuf.message import Message as ProtobufMessage
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import TraceItemTableRequest
from sentry_protos.snuba.v1.request_common_pb2 import TraceItemType
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeAggregation,
    AttributeKey,
    AttributeValue,
    ExtrapolationMode,
    Function,
)
from sentry_protos.snuba.v1.trace_item_filter_pb2 import (
    AndFilter,
    ComparisonFilter,
    ExistsFilter,
    NotFilter,
    OrFilter,
    TraceItemFilter,
)

from snuba.query.conditions import combine_and_conditions, combine_or_conditions
from snuba.query.dsl import CurriedFunctions as cf
from snuba.query.dsl import Functions as f
from snuba.query.dsl import if_cond, literal, literals_array, not_cond, or_cond
from snuba.query.expressions import Argument, Expression, FunctionCall, Lambda
from snuba.state.sentry_options import get_option
from snuba.web.rpc.common.common import (
    get_field_existence_expression,
    trace_item_filters_to_expression,
)
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException

HISTOGRAM_METRIC_TYPE = "histogram"

_METRIC_TYPE = AttributeKey(name="sentry.metric_type", type=AttributeKey.TYPE_STRING)
_VALUE = AttributeKey(name="sentry.value", type=AttributeKey.TYPE_DOUBLE)
_LOWERS = AttributeKey(name="sentry._internal.bucket_lowers", type=AttributeKey.TYPE_ARRAY_DOUBLE)
_UPPERS = AttributeKey(name="sentry._internal.bucket_uppers", type=AttributeKey.TYPE_ARRAY_DOUBLE)
_COUNTS = AttributeKey(name="sentry._internal.bucket_counts", type=AttributeKey.TYPE_ARRAY_INT)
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
            outcomes = [_histogram_row_outcomes(child) for child in trace_filter.and_filter.filters]
            return all(can_pass for can_pass, _ in outcomes), any(
                can_fail for _, can_fail in outcomes
            )
        case "or_filter":
            outcomes = [_histogram_row_outcomes(child) for child in trace_filter.or_filter.filters]
            return any(can_pass for can_pass, _ in outcomes), all(
                can_fail for _, can_fail in outcomes
            )
        case "not_filter":
            # NOT applies to the AND of its filters.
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
            return any(equals(allowed) for allowed in value.val_str_array.values)
        case ComparisonFilter.OP_NOT_IN:
            return not any(equals(excluded) for excluded in value.val_str_array.values)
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
    attribute_key_to_expression: Callable[[AttributeKey], Expression], point_bound: AttributeKey
) -> FunctionCall:
    """
    Return the point's min or max, or `sentry.value` for a row without buckets. Relay writes
    both on every histogram row, from the outer bucket bounds when OTLP has none.
    """
    point = attribute_key_to_expression(point_bound)
    return f.multiIf(
        get_field_existence_expression(point), point, attribute_key_to_expression(_VALUE)
    )


def _point_counts(
    attribute_key_to_expression: Callable[[AttributeKey], Expression], points_per_bucket: int
) -> FunctionCall:
    """Splits each bucket's count evenly over the bucket's points, 1 for a row without buckets."""
    return _per_point(
        attribute_key_to_expression,
        f.arrayMap(
            Lambda(
                None,
                ("bucket_count",),
                f.arrayWithConstant(
                    points_per_bucket, f.divide(Argument(None, "bucket_count"), points_per_bucket)
                ),
            ),
            attribute_key_to_expression(_COUNTS),
        ),
        literal(1.0),
        f"__histogram_point_counts_{points_per_bucket}",
    )


# Lambda argument names for one point of a row's buckets, its share of the bucket's count,
# and its weight.
_POINT = "histogram_point"
_POINT_COUNT = "histogram_point_count"
_POINT_WEIGHT = "histogram_point_weight"


def _and_filter(*filters: TraceItemFilter) -> TraceItemFilter:
    return TraceItemFilter(and_filter=AndFilter(filters=filters))


def _or_filter(*filters: TraceItemFilter) -> TraceItemFilter:
    return TraceItemFilter(or_filter=OrFilter(filters=filters))


def _not_filter(trace_filter: TraceItemFilter) -> TraceItemFilter:
    return TraceItemFilter(not_filter=NotFilter(filters=[trace_filter]))


def _compare(
    key: AttributeKey, op: ComparisonFilter.Op.ValueType, number: float
) -> TraceItemFilter:
    return TraceItemFilter(
        comparison_filter=ComparisonFilter(key=key, op=op, value=AttributeValue(val_double=number))
    )


def _is_value_comparison(trace_filter: TraceItemFilter) -> bool:
    # A comparison to null reads the same on every point, so it stays a row condition.
    comparison = trace_filter.comparison_filter
    return (
        trace_filter.WhichOneof("value") == "comparison_filter"
        and comparison.key.name == _VALUE.name
        and not comparison.value.is_null
        and comparison.value.WhichOneof("value") not in (None, "val_null")
    )


def _get_compared_numbers(value: AttributeValue) -> list[float]:
    match value.WhichOneof("value"):
        case "val_double" | "val_float" | "val_int" as value_type:
            return [float(getattr(value, value_type))]
        case "val_double_array" | "val_float_array" | "val_int_array" as value_type:
            return [float(number) for number in getattr(value, value_type).values]
    raise BadSnubaRPCRequestException(
        "A filter on sentry.value for histogram metrics must compare it to numbers"
    )


def _unsupported_comparison(comparison: ComparisonFilter) -> BadSnubaRPCRequestException:
    return BadSnubaRPCRequestException(
        f"{ComparisonFilter.Op.Name(comparison.op)} on sentry.value is not supported for "
        "histogram metrics"
    )


def _row_range_contains(number: float) -> TraceItemFilter:
    return _and_filter(
        _compare(_MIN, ComparisonFilter.OP_LESS_THAN_OR_EQUALS, number),
        _compare(_MAX, ComparisonFilter.OP_GREATER_THAN_OR_EQUALS, number),
    )


def _row_range_is_only(number: float) -> TraceItemFilter:
    return _and_filter(
        _compare(_MIN, ComparisonFilter.OP_EQUALS, number),
        _compare(_MAX, ComparisonFilter.OP_EQUALS, number),
    )


def _some_point_can_pass(comparison: ComparisonFilter) -> TraceItemFilter:
    """
    Return a filter on a histogram row's min and max that passes when at least one of the
    row's points could pass the comparison on `sentry.value`.
    """
    numbers = _get_compared_numbers(comparison.value)
    match comparison.op:
        case ComparisonFilter.OP_GREATER_THAN | ComparisonFilter.OP_GREATER_THAN_OR_EQUALS:
            return _compare(_MAX, comparison.op, numbers[0])
        case ComparisonFilter.OP_LESS_THAN | ComparisonFilter.OP_LESS_THAN_OR_EQUALS:
            return _compare(_MIN, comparison.op, numbers[0])
        case ComparisonFilter.OP_EQUALS | ComparisonFilter.OP_IN:
            return _or_filter(*(_row_range_contains(number) for number in numbers))
        case ComparisonFilter.OP_NOT_EQUALS | ComparisonFilter.OP_NOT_IN:
            return _not_filter(_or_filter(*(_row_range_is_only(number) for number in numbers)))
    raise _unsupported_comparison(comparison)


def _every_point_passes(comparison: ComparisonFilter) -> TraceItemFilter:
    """
    Return a filter on a histogram row's min and max that passes when all of the row's
    points pass the comparison on `sentry.value`.
    """
    numbers = _get_compared_numbers(comparison.value)
    match comparison.op:
        case ComparisonFilter.OP_GREATER_THAN | ComparisonFilter.OP_GREATER_THAN_OR_EQUALS:
            return _compare(_MIN, comparison.op, numbers[0])
        case ComparisonFilter.OP_LESS_THAN | ComparisonFilter.OP_LESS_THAN_OR_EQUALS:
            return _compare(_MAX, comparison.op, numbers[0])
        case ComparisonFilter.OP_EQUALS | ComparisonFilter.OP_IN:
            return _or_filter(*(_row_range_is_only(number) for number in numbers))
        case ComparisonFilter.OP_NOT_EQUALS | ComparisonFilter.OP_NOT_IN:
            return _not_filter(_or_filter(*(_row_range_contains(number) for number in numbers)))
    raise _unsupported_comparison(comparison)


def _rewrite_value_comparisons(trace_filter: TraceItemFilter, every_point: bool) -> TraceItemFilter:
    """
    Rewrite each comparison on `sentry.value` into one on a histogram row's min and max. A
    histogram row's value is its point's sum, so it can't be compared directly.

    The rewritten filter passes a row when at least one of its points could pass the original
    filter, or, with `every_point`, only when all of them do. Rows without buckets keep the
    original comparison, since their value is their only point.
    """
    match trace_filter.WhichOneof("value"):
        case "and_filter":
            return _and_filter(
                *(
                    _rewrite_value_comparisons(child, every_point)
                    for child in trace_filter.and_filter.filters
                )
            )
        case "or_filter":
            return _or_filter(
                *(
                    _rewrite_value_comparisons(child, every_point)
                    for child in trace_filter.or_filter.filters
                )
            )
        case "not_filter":
            # Some point can pass NOT (a AND b) when not every point passes (a AND b), and
            # the other way around.
            return TraceItemFilter(
                not_filter=NotFilter(
                    filters=[
                        _rewrite_value_comparisons(child, not every_point)
                        for child in trace_filter.not_filter.filters
                    ]
                )
            )
    if not _is_value_comparison(trace_filter):
        return trace_filter

    comparison = trace_filter.comparison_filter
    if every_point:
        row_range_condition = _every_point_passes(comparison)
    else:
        row_range_condition = _some_point_can_pass(comparison)
    has_min_and_max = TraceItemFilter(exists_filter=ExistsFilter(key=_MIN))
    return _or_filter(
        _and_filter(_not_filter(has_min_and_max), trace_filter),
        _and_filter(has_min_and_max, row_range_condition),
    )


def histogram_row_filter(trace_filter: TraceItemFilter) -> TraceItemFilter:
    """
    Return the filter for the rows a histogram aggregation reads: those with at least one
    point that could pass `trace_filter`.
    """
    return _rewrite_value_comparisons(trace_filter, every_point=False)


def _point_comparison(comparison: ComparisonFilter) -> Expression:
    """Return whether the point `_POINT` passes a comparison on `sentry.value`."""
    point = Argument(None, _POINT)
    numbers = _get_compared_numbers(comparison.value)
    match comparison.op:
        case ComparisonFilter.OP_GREATER_THAN:
            return f.greater(point, numbers[0])
        case ComparisonFilter.OP_GREATER_THAN_OR_EQUALS:
            return f.greaterOrEquals(point, numbers[0])
        case ComparisonFilter.OP_LESS_THAN:
            return f.less(point, numbers[0])
        case ComparisonFilter.OP_LESS_THAN_OR_EQUALS:
            return f.lessOrEquals(point, numbers[0])
        case ComparisonFilter.OP_EQUALS | ComparisonFilter.OP_IN:
            return f.has(literals_array(None, [literal(number) for number in numbers]), point)
        case ComparisonFilter.OP_NOT_EQUALS | ComparisonFilter.OP_NOT_IN:
            return not_cond(
                f.has(literals_array(None, [literal(number) for number in numbers]), point)
            )
    raise _unsupported_comparison(comparison)


def _point_condition(
    trace_filter: TraceItemFilter,
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
) -> Expression:
    """
    Return whether the point `_POINT` passes the filter. Conditions on other attributes read
    them from the point's row.
    """
    match trace_filter.WhichOneof("value"):
        case "and_filter":
            conditions = [
                _point_condition(child, attribute_key_to_expression)
                for child in trace_filter.and_filter.filters
            ]
            return combine_and_conditions(conditions) if conditions else literal(True)
        case "or_filter":
            conditions = [
                _point_condition(child, attribute_key_to_expression)
                for child in trace_filter.or_filter.filters
            ]
            return combine_or_conditions(conditions) if conditions else literal(False)
        case "not_filter":
            conditions = [
                _point_condition(child, attribute_key_to_expression)
                for child in trace_filter.not_filter.filters
            ]
            return not_cond(combine_and_conditions(conditions)) if conditions else literal(False)
    if _is_value_comparison(trace_filter):
        return _point_comparison(trace_filter.comparison_filter)
    return trace_item_filters_to_expression(
        TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED,
        trace_filter,
        attribute_key_to_expression,
        membership_as_has=True,
    )


def _point_condition_on_value(
    trace_filter: TraceItemFilter,
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
) -> Expression:
    """
    Return `_point_condition` without the top-level conditions that don't read
    `sentry.value`. The aggregate's condition already checks those once per row, and here
    they would run once per point.
    """
    if trace_filter.WhichOneof("value") == "and_filter":
        trace_filter = _and_filter(
            *(child for child in trace_filter.and_filter.filters if _references(child, _VALUE.name))
        )
    return _point_condition(trace_filter, attribute_key_to_expression)


def _passing_points(points: Expression, point_passes: Expression) -> FunctionCall:
    return f.arrayFilter(Lambda(None, (_POINT,), point_passes), points)


def _passing_point_weights(
    weights: Expression, points: Expression, point_passes: Expression
) -> FunctionCall:
    return f.arrayFilter(Lambda(None, (_POINT_WEIGHT, _POINT), point_passes), weights, points)


def _sum_over_passing_points(
    term: Expression, point_passes: Expression, points: Expression, point_counts: Expression
) -> FunctionCall:
    """
    Sum `term` over the points that pass. `term` can read the point `_POINT` and its share
    of the bucket's count `_POINT_COUNT`.
    """
    # A row without buckets has a nullable point, which arraySum doesn't take.
    passing_term = f.assumeNotNull(f.multiIf(point_passes, term, 0))
    return f.arraySum(
        Lambda(None, (_POINT, _POINT_COUNT), passing_term),
        points,
        point_counts,
    )


def bucket_aggregation_to_expression(
    aggregation: AttributeConditionalAggregation,
    condition: Expression,
    attribute_key_to_expression: Callable[[AttributeKey], Expression],
    sampling_weight: Expression | None,
) -> Expression:
    """
    `condition` must select the rows from `histogram_row_filter`.

    A filter on `sentry.value` applies to each point of a row's buckets. A row where every
    point passes is aggregated whole, as if there were no filter, so it doesn't read its
    arrays.
    """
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

    # Read once so the points and their weights line up. It's part of the aliases, so
    # percentiles built before and after the option changes don't share them.
    points_per_bucket = max(1, get_option("histogram_points_per_bucket", 10))
    weight = sampling_weight if sampling_weight is not None else literal(1.0)
    # The weights only depend on the extrapolation mode, so percentiles share them.
    extrapolation_mode = ExtrapolationMode.Name(aggregation.extrapolation_mode)

    points = _points(attribute_key_to_expression, points_per_bucket)
    weights = _point_weights(
        attribute_key_to_expression,
        weight,
        points_per_bucket,
        f"__histogram_weights_{extrapolation_mode}_{points_per_bucket}",
    )
    row_count: Expression = _row_count(attribute_key_to_expression)
    row_sum: Expression = attribute_key_to_expression(_VALUE)
    row_min: Expression = _row_bound(attribute_key_to_expression, _MIN)
    row_max: Expression = _row_bound(attribute_key_to_expression, _MAX)
    row_points: Expression = points
    row_weights: Expression = weights

    if _references(aggregation.filter, _VALUE.name):
        point_passes = _point_condition_on_value(aggregation.filter, attribute_key_to_expression)
        point_counts = _point_counts(attribute_key_to_expression, points_per_bucket)
        point = Argument(None, _POINT)
        point_count = Argument(None, _POINT_COUNT)
        every_point_passes = trace_item_filters_to_expression(
            TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED,
            _rewrite_value_comparisons(aggregation.filter, every_point=True),
            attribute_key_to_expression,
            membership_as_has=True,
        )
        # The -If aggregates skip the rows outside `condition`, but still compute their
        # arguments for them, so those rows take the whole-row expressions too.
        use_whole_row = or_cond(every_point_passes, not_cond(condition))

        row_count = f.multiIf(
            use_whole_row,
            row_count,
            _sum_over_passing_points(point_count, point_passes, points, point_counts),
        )
        row_sum = f.multiIf(
            use_whole_row,
            row_sum,
            _sum_over_passing_points(
                f.multiply(point, point_count), point_passes, points, point_counts
            ),
        )
        row_min = f.multiIf(
            use_whole_row,
            row_min,
            f.arrayReduce("minOrNull", _passing_points(points, point_passes)),
        )
        row_max = f.multiIf(
            use_whole_row,
            row_max,
            f.arrayReduce("maxOrNull", _passing_points(points, point_passes)),
        )
        row_points = f.multiIf(use_whole_row, points, _passing_points(points, point_passes))
        row_weights = f.multiIf(
            use_whole_row, weights, _passing_point_weights(weights, points, point_passes)
        )

    weighted_count = f.multiply(row_count, weight)
    weighted_sum = f.multiply(row_sum, weight)

    alias_dict = {"alias": aggregation.label} if aggregation.label else {}
    match aggregation.aggregate:
        case Function.FUNCTION_COUNT:
            return f.round(f.sumIfOrNull(weighted_count, condition), **alias_dict)
        case Function.FUNCTION_SUM:
            return f.sumIfOrNull(weighted_sum, condition, **alias_dict)
        case Function.FUNCTION_AVG | Function.FUNCTION_AVERAGE:
            return f.divide(
                f.sumIfOrNull(weighted_sum, condition),
                f.sumIfOrNull(weighted_count, condition),
                **alias_dict,
            )
        case Function.FUNCTION_MIN:
            return f.minIfOrNull(row_min, condition, **alias_dict)
        case Function.FUNCTION_MAX:
            return f.maxIfOrNull(row_max, condition, **alias_dict)
    # BFloat16 keeps percentiles both fast and accurate over the bucket points:
    # - t-digest merges points across bucket boundaries, so it interpolates into empty
    #   buckets and can return values no observation had. Its result also depends on row order.
    # - exact keeps every distinct point, and every row's outer buckets end at that row's own
    #   min and max, so its memory grows with the number of rows.
    # - BFloat16 keys its state by the 16-bit value, so its memory is fixed (at most 65536
    #   keys) however many rows it reads. The cost is precision: it truncates values to 8
    #   bits of mantissa, so a result can be up to 0.78% closer to zero.
    return cf.quantileBFloat16WeightedArrayIfOrNull(_PERCENTILES[aggregation.aggregate])(
        row_points,
        row_weights,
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
        isinstance(message, AttributeKey) and message.name == attribute_name
        for message in _messages(trace_filter)
    )


def _can_read_histogram_rows(
    aggregation: AttributeAggregation | AttributeConditionalAggregation,
) -> bool:
    if isinstance(aggregation, AttributeAggregation) or not aggregation.HasField("filter"):
        return True
    can_pass, _ = _histogram_row_outcomes(aggregation.filter)
    return can_pass


def apply_value_filter_to_histogram_points(
    request: TraceItemTableRequest | TimeSeriesRequest,
) -> None:
    """
    Move a request filter on `sentry.value` into each histogram aggregation, where it applies
    to every point of a row's buckets, since a histogram row's value is its point's sum. The
    request keeps the rows with at least one point that could pass.

    Any other aggregation that can read histogram rows would see them filtered by their min
    and max instead, so such a request is rejected.
    """
    if not request.HasField("filter") or not _references(request.filter, _VALUE.name):
        return
    aggregations = [
        message
        for message in _messages(request)
        if isinstance(message, AttributeConditionalAggregation)
        and is_histogram_aggregation(message)
    ]
    if not aggregations:
        return
    if any(
        isinstance(message, (AttributeAggregation, AttributeConditionalAggregation))
        and not is_histogram_aggregation(message)
        and _can_read_histogram_rows(message)
        for message in _messages(request)
    ):
        raise BadSnubaRPCRequestException(
            "A filter on sentry.value can't combine histogram metric aggregations with "
            "aggregations that can also read histogram rows. Filter those on "
            "sentry.metric_type to exclude histograms."
        )
    for aggregation in aggregations:
        aggregation.filter.CopyFrom(_and_filter(aggregation.filter, request.filter))
    request.filter.CopyFrom(histogram_row_filter(request.filter))
