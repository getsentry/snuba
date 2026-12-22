import uuid
from collections.abc import Sequence
from dataclasses import replace
from itertools import islice
from typing import Any

import sentry_sdk
from google.protobuf.json_format import MessageToDict
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import (
    AggregationComparisonFilter,
    AggregationFilter,
    Column,
    TraceItemColumnValues,
    TraceItemTableRequest,
    TraceItemTableResponse,
)
from sentry_protos.snuba.v1.request_common_pb2 import (
    PageToken,
    RequestMeta,
    TraceItemType,
)
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import (
    AttributeKey,
    ExtrapolationMode,
    Function,
    VirtualColumnContext,
)

from snuba.attribution.appid import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.datasets.entities.entity_key import EntityKey
from snuba.datasets.entities.factory import get_entity
from snuba.datasets.pluggable_dataset import PluggableDataset
from snuba.downsampled_storage_tiers import Tier
from snuba.protos.common import (
    ARRAY_TYPES,
    NORMALIZED_COLUMNS_EAP_ITEMS,
    TYPED_ARRAY_MAP_COLUMNS,
    NormalizedColumn,
    coalesced_attribute_names,
    first_present_value,
    key_existence_conditions,
    type_array_typed_columns_select_expressions,
)
from snuba.query import LimitBy, OrderBy, OrderByDirection, SelectedExpression
from snuba.query.conditions import combine_or_conditions
from snuba.query.data_source.simple import Entity
from snuba.query.dsl import Functions as f
from snuba.query.dsl import and_cond, arrayElement, if_cond, literal, literals_array, or_cond
from snuba.query.dsl import column as snuba_column
from snuba.query.expressions import (
    Column as ColumnExpr,
)
from snuba.query.expressions import (
    Expression,
    FunctionCall,
    SubscriptableReference,
)
from snuba.query.expressions import (
    Literal as LiteralExpr,
)
from snuba.query.logical import Query
from snuba.query.query_settings import HTTPQuerySettings
from snuba.request import Request as SnubaRequest
from snuba.utils.metrics.timer import Timer
from snuba.web.query import run_query
from snuba.web.rpc import RPCEndpoint
from snuba.web.rpc.common.aggregation import (
    aggregation_to_expression,
    get_average_sample_rate_column,
    get_confidence_interval_column,
    get_count_column,
)
from snuba.web.rpc.common.common import (
    add_existence_check_to_map_attribute_reads,
    attribute_key_to_expression,
    attribute_key_to_expression_for,
    base_conditions_and,
    get_field_existence_expression,
    semver_sort_key,
    timestamp_in_range_condition,
    trace_item_filters_to_expression,
    treeify_or_and_conditions,
    typed_array_select_subcolumn_name,
    use_sampling_factor,
    valid_sampling_factor_conditions,
)
from snuba.web.rpc.common.cross_item_queries import (
    apply_cross_item_outer_query_settings,
    get_trace_ids_sql_for_cross_item_query,
    trace_id_in_subquery_condition,
)
from snuba.web.rpc.common.debug_info import (
    extract_response_meta,
)
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException
from snuba.web.rpc.common.formula_ops import (
    AGGREGATION_COMPARISON_OP_TO_EXPR,
    COLUMN_OP_TO_EXPR,
    FORMULA_CONDITION_OP_TO_EXPR,
)
from snuba.web.rpc.common.histogram_aggregation import (
    apply_value_filter_to_histogram_points,
)
from snuba.web.rpc.common.pagination import FlexibleTimeWindowPageWithFilters
from snuba.web.rpc.common.trace_item_table import convert_results
from snuba.web.rpc.proto_visitor import (
    AggregationToConditionalAggregationVisitor,
    ColumnWrapper,
    ContainsAggregateVisitor,
    GetColumnAggregationsVisitor,
    TraceItemTableRequestWrapper,
)
from snuba.web.rpc.storage_routing.common import encode_routing_hint
from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import (
    TimeWindow,
)
from snuba.web.rpc.v1.visitors.sparse_aggregate_attribute_transformer import (
    SparseAggregateAttributeTransformer,
)
from snuba.web.rpc.v1.visitors.time_series_request_visitor import (
    RejectTimestampAsStringVisitor,
)
from snuba.web.rpc.v1.visitors.trace_item_table_request_visitor import (
    NormalizeFormulaLabelsVisitor,
    SetAggregateLabelsVisitor,
    SetColumnLabelsVisitor,
)

_DEFAULT_ROW_LIMIT = 10_000


def _coalesced_reads_of(to_column_name: str) -> dict[Expression, Expression]:
    """Map the alias-free coalesced reads of ``to_column_name`` to a plain read of it.

    When ``to_column_name`` has aliases in sentry-conventions, attribute reads of it
    coalesce over all of them (see ``coalesced_attribute_names``): SELECT uses
    ``attributes_string[...]`` operands, filters use ``arrayElement`` operands, and the
    existence guard ORs one ``has(mapKeys(...))`` per name.
    """
    names = coalesced_attribute_names(to_column_name)
    if len(names) == 1:
        return {}
    col_name = "attributes_string"
    col = snuba_column(col_name)
    existences = key_existence_conditions(col_name, names)
    subscript_reads: list[Expression] = [
        SubscriptableReference(alias=None, column=col, key=literal(name)) for name in names
    ]
    element_reads: list[Expression] = [arrayElement(None, col, literal(name)) for name in names]
    return {
        first_present_value(subscript_reads, existences): subscript_reads[0],
        first_present_value(element_reads, existences): element_reads[0],
        combine_or_conditions(existences): existences[0],
    }


def _apply_virtual_columns(
    query: Query,
    virtual_column_contexts: Sequence[VirtualColumnContext],
    item_type: TraceItemType.ValueType,
) -> None:
    """Injects virtual column mappings into the clickhouse query. Works with NORMALIZED_COLUMNS on the table or
    dynamic columns in attr_str

    attr_num not supported because mapping on floats is a bad idea

    Example:

        SELECT
          project_name AS `project_name`,
          attr_str['release'] AS `release`,
          attr_str['sentry.sdk.name'] AS `sentry.sdk.name`,
        ... rest of query

        contexts:
            [   {from_column_name: project_id, to_column_name: project_name, value_map: {1: "sentry", 2: "snuba"}} ]


        Query will be transformed into:

        SELECT
        -- see the project name column transformed and the value mapping injected
          transform( CAST( project_id, 'String'), array( '1', '2'), array( 'sentry', 'snuba'), 'unknown') AS `project_name`,
        --
          attr_str['release'] AS `release`,
          attr_str['sentry.sdk.name'] AS `sentry.sdk.name`,
        ... rest of query

    """

    if not virtual_column_contexts:
        return

    mapped_column_to_context = {c.to_column_name: c for c in virtual_column_contexts}

    # A virtual column replaces every read of its name. If the name has aliases, the
    # read is coalesced, and transform_expressions below would only rewrite the
    # to_column_name operands, so the alias operands would leak raw stored values
    # (or NULL when no key is set). Collapse coalesced reads to a single-key read first.
    coalesced_reads: dict[Expression, Expression] = {}
    for context in virtual_column_contexts:
        coalesced_reads.update(_coalesced_reads_of(context.to_column_name))

    def collapse_coalesced_reads(expression: Expression) -> Expression:
        plain_read = coalesced_reads.get(replace(expression, alias=None))
        if plain_read is None:
            return expression
        return replace(plain_read, alias=expression.alias)

    if coalesced_reads:
        query.transform_expressions(collapse_coalesced_reads)

    def transform_expressions(expression: Expression) -> Expression:
        # An attribute read appears as attributes_string[key] (SELECT / group by),
        # as arrayElement over attributes_string (value), or as the existence guard
        # has(mapKeys(attributes_string), key) (see snuba.query.dsl.map_key_exists).
        # For a virtual column the value forms map to the value transform and the
        # existence guard maps to the backing column, so filters resolve against
        # from_column_name.
        is_existence = False
        if isinstance(expression, SubscriptableReference):
            if expression.column.column_name != "attributes_string":
                return expression
            key = str(expression.key.value)
        elif (
            isinstance(expression, FunctionCall)
            and expression.function_name == "has"
            and len(expression.parameters) == 2
            and isinstance(expression.parameters[0], FunctionCall)
            and expression.parameters[0].function_name == "mapKeys"
            and len(expression.parameters[0].parameters) == 1
            and isinstance(expression.parameters[0].parameters[0], ColumnExpr)
            and expression.parameters[0].parameters[0].column_name == "attributes_string"
            and isinstance(expression.parameters[1], LiteralExpr)
        ):
            key = str(expression.parameters[1].value)
            is_existence = True
        elif (
            isinstance(expression, FunctionCall)
            and expression.function_name == "arrayElement"
            and isinstance(expression.parameters[0], ColumnExpr)
            and expression.parameters[0].column_name == "attributes_string"
            and isinstance(expression.parameters[1], LiteralExpr)
        ):
            key = str(expression.parameters[1].value)
        else:
            return expression

        context = mapped_column_to_context.get(key)
        if context is None:
            return expression

        from_column_type = NORMALIZED_COLUMNS_EAP_ITEMS.get(
            context.from_column_name,
            NormalizedColumn(
                column_name=context.from_column_name, value_types=[AttributeKey.TYPE_STRING]
            ),
        ).value_types[0]
        from_column = attribute_key_to_expression(
            AttributeKey(name=context.from_column_name, type=from_column_type), item_type
        )
        if is_existence:
            return get_field_existence_expression(from_column)
        return f.transform(
            f.CAST(f.ifNull(from_column, literal("")), "String"),
            literals_array(None, [literal(k) for k in context.value_map]),
            literals_array(None, [literal(v) for v in context.value_map.values()]),
            literal(context.default_value if context.default_value != "" else "unknown"),
            alias=context.to_column_name,
        )

    query.transform_expressions(transform_expressions)


def aggregation_filter_to_expression(
    agg_filter: AggregationFilter, request_meta: RequestMeta
) -> Expression:
    match agg_filter.WhichOneof("value"):
        case "comparison_filter":
            op_expr = AGGREGATION_COMPARISON_OP_TO_EXPR.get(agg_filter.comparison_filter.op)
            if op_expr is None:
                raise BadSnubaRPCRequestException(
                    f"Unsupported aggregation filter op: {AggregationComparisonFilter.Op.Name(agg_filter.comparison_filter.op)}"
                )
            if agg_filter.comparison_filter.HasField(
                "formula"
            ) and agg_filter.comparison_filter.HasField("conditional_aggregation"):
                raise BadSnubaRPCRequestException(
                    "Cannot use formula and conditional aggregation in the same ComparisonFilter"
                )
            if agg_filter.comparison_filter.HasField("formula"):
                return op_expr(
                    _formula_to_expression(agg_filter.comparison_filter.formula, request_meta),
                    agg_filter.comparison_filter.val,
                )
            return op_expr(
                aggregation_to_expression(
                    agg_filter.comparison_filter.conditional_aggregation,
                    attribute_key_to_expression_for(request_meta.trace_item_type),
                    use_sampling_factor(request_meta),
                ),
                agg_filter.comparison_filter.val,
            )
        case "and_filter":
            if len(agg_filter.and_filter.filters) < 2:
                raise BadSnubaRPCRequestException(
                    f"AND filter must have at least two filters, only got {len(agg_filter.and_filter.filters)}"
                )
            return and_cond(
                *(
                    aggregation_filter_to_expression(x, request_meta)
                    for x in agg_filter.and_filter.filters
                )
            )
        case "or_filter":
            if len(agg_filter.or_filter.filters) < 2:
                raise BadSnubaRPCRequestException(
                    f"OR filter must have at least two filters, only got {len(agg_filter.or_filter.filters)}"
                )
            return or_cond(
                *(
                    aggregation_filter_to_expression(x, request_meta)
                    for x in agg_filter.or_filter.filters
                )
            )
        case default:
            raise BadSnubaRPCRequestException(f"Unsupported aggregation filter type: {default}")


def _groupby_order_by_expression(
    attr_key: AttributeKey, item_type: TraceItemType.ValueType
) -> Expression:
    """
    Maps an attribute key used in GROUP BY / ORDER BY to its expression.

    `sentry.timestamp` groups/orders on the raw primary-key `timestamp` column (not the
    SELECT's `CAST(timestamp, 'Float64')`) so ClickHouse can read in primary-key order
    while keeping the cast valid as a function of the grouped column. TYPE_ARRAY keys are
    rejected upstream (see _validate_select_and_groupby / _validate_order_by), so they
    never reach here.

    The SORT_SEMVER (semver) ordering is applied by `_convert_order_by`, not here, so
    GROUP BY keeps the raw expression while ORDER BY can wrap it in the semver key.
    ClickHouse accepts ORDER BY on a function of a GROUP BY key, so the two can differ.
    """
    if attr_key.name == "sentry.timestamp":
        return snuba_column("timestamp")
    return attribute_key_to_expression(attr_key, item_type)


def _convert_order_by(
    groupby: list[Expression],
    order_by: Sequence[TraceItemTableRequest.OrderBy],
    request_meta: RequestMeta,
) -> Sequence[OrderBy]:
    res: list[OrderBy] = []
    for i, x in enumerate(order_by):
        direction = OrderByDirection.DESC if x.descending else OrderByDirection.ASC

        # OPTIMIZATION: If the first ORDER BY is timestamp and there is only 1
        # project and no group bys, it means we can replace it with the following
        # ORDER BY which matches the table's ORDER BY to take advantage of the
        # `optimize_read_in_order` setting.
        if (
            i == 0
            and len(request_meta.project_ids) == 1
            and len(groupby) == 0
            and x.column.HasField("key")
            and x.column.key.name == "sentry.timestamp"
        ):
            res.extend(
                [
                    OrderBy(
                        direction=direction,
                        expression=snuba_column("organization_id"),
                    ),
                    OrderBy(
                        direction=direction,
                        expression=snuba_column("project_id"),
                    ),
                    OrderBy(
                        direction=direction,
                        expression=snuba_column("item_type"),
                    ),
                    OrderBy(
                        direction=direction,
                        expression=snuba_column("timestamp"),
                    ),
                ]
            )
        elif x.column.HasField("key"):
            # `sentry.timestamp` maps to `CAST(timestamp, 'Float64')`; the cast stops
            # ClickHouse from sorting against the primary-key `timestamp` column. The
            # cast is monotonic, so ordering by the raw DateTime column yields the same
            # order while staying read-in-order friendly. (The i == 0 / single-project /
            # no-groupby branch above already expands to the full table sort key; this
            # covers `sentry.timestamp` ordering anywhere else.) GROUP BY uses the same
            # expression so an aggregation query that orders by `sentry.timestamp` stays
            # valid.
            expression = _groupby_order_by_expression(x.column.key, request_meta.trace_item_type)
            # SORT_SEMVER: client-driven semver ordering, string columns only
            # (numeric/timestamp columns already sort numerically).
            if (
                x.sort == TraceItemTableRequest.OrderBy.SORT_SEMVER
                and x.column.key.type == AttributeKey.TYPE_STRING
            ):
                expression = semver_sort_key(expression)
            res.append(
                OrderBy(
                    direction=direction,
                    expression=expression,
                )
            )
        elif x.column.HasField("conditional_aggregation"):
            res.append(
                OrderBy(
                    direction=direction,
                    expression=aggregation_to_expression(
                        x.column.conditional_aggregation,
                        attribute_key_to_expression_for(request_meta.trace_item_type),
                        use_sampling_factor(request_meta),
                    ),
                )
            )
        elif x.column.HasField("formula"):
            res.append(
                OrderBy(
                    direction=direction,
                    expression=_formula_to_expression(x.column.formula, request_meta),
                )
            )
    return res


def _strip_aliases(expression: Expression) -> Expression:
    """Removes aliases from an expression tree (all nodes) so it is safe to use in a
    ``LIMIT BY`` clause, where ``expr AS alias`` is only valid when the alias is declared
    in the SELECT. Called after all query transforms since e.g. virtual-column rewriting
    re-applies aliases."""
    return expression.transform(lambda e: replace(e, alias=None))


def _convert_limit_by(
    limit_by: TraceItemTableRequest.LimitBy,
    selected_columns: Sequence[SelectedExpression],
    item_type: TraceItemType.ValueType,
) -> LimitBy | None:
    """Translates the request's ``limit_by`` into a ``LimitBy`` (ClickHouse ``LIMIT n BY``).

    Each entry is either a column key, converted to its attribute expression, or the
    label of a selected column, resolved to the expression selected under that label.
    Returns ``None`` when no ``limit_by`` is set. Aggregations and array attributes are
    rejected upstream in ``_validate_limit_by``.

    The alias is stripped from each expression so the clause emits the bare expression
    (``LIMIT n BY expr``); keeping the alias would emit ``expr AS alias``, which is
    invalid in a LIMIT BY when the alias is not already declared in the SELECT.
    """
    if not limit_by.columns:
        return None
    label_to_expression = {c.name: c.expression for c in selected_columns}
    columns: list[Expression] = []
    for limit_by_column in limit_by.columns:
        which = limit_by_column.WhichOneof("column")
        if which == "key":
            columns.append(
                _strip_aliases(attribute_key_to_expression(limit_by_column.key, item_type))
            )
        elif which == "label":
            expression = label_to_expression.get(limit_by_column.label)
            if expression is None:
                raise BadSnubaRPCRequestException(
                    f"limit_by column '{limit_by_column.label}' is not a selected column"
                )
            columns.append(_strip_aliases(expression))
        else:
            raise BadSnubaRPCRequestException("limit_by column must specify a key or a label")
    return LimitBy(limit=limit_by.limit, columns=columns)


def _get_reliability_context_columns(
    column: Column, request_meta: RequestMeta
) -> list[SelectedExpression]:
    """
    extrapolated aggregates need to request extra columns to calculate the reliability of the result.
    this function returns the list of columns that need to be requested.

    If alias_prefix is provided, it will be prepended to the alias of the returned columns.
    """

    if column.HasField("formula"):
        # also query for the left and right parts of the formula separately
        # this will be used later to calculate the reliability of the formula
        # ex: SELECT agg1/agg2 will become SELECT agg1/agg2, agg1, agg2
        context_cols = []
        for col in [column.formula.left, column.formula.right]:
            if not col.HasField("formula"):
                context_cols.append(
                    SelectedExpression(
                        name=col.label,
                        expression=_column_to_expression(col, request_meta),
                    )
                )
            context_cols.extend(_get_reliability_context_columns(col, request_meta))

        return context_cols

    if column.HasField("conditional_formula"):
        context_cols = []
        conditional = column.conditional_formula

        if conditional.HasField("condition"):
            for col in [conditional.condition.left, conditional.condition.right]:
                context_cols.extend(_get_reliability_context_columns(col, request_meta))

        # Note: 'match' is a Python keyword, so use getattr
        for col in [conditional.match, conditional.default]:
            if (
                not col.HasField("formula")
                and not col.HasField("conditional_formula")
                and col.label
            ):
                context_cols.append(
                    SelectedExpression(
                        name=col.label,
                        expression=_column_to_expression(col, request_meta),
                    )
                )
            context_cols.extend(_get_reliability_context_columns(col, request_meta))

        return context_cols

    if not (column.HasField("conditional_aggregation")):
        return []

    if column.conditional_aggregation.extrapolation_mode in [
        ExtrapolationMode.EXTRAPOLATION_MODE_SAMPLE_WEIGHTED,
        ExtrapolationMode.EXTRAPOLATION_MODE_CLIENT_ONLY,
        ExtrapolationMode.EXTRAPOLATION_MODE_SERVER_ONLY,
    ]:
        context_columns = []
        confidence_interval_column = get_confidence_interval_column(
            column.conditional_aggregation,
            attribute_key_to_expression_for(request_meta.trace_item_type),
        )
        if confidence_interval_column is not None:
            context_columns.append(
                SelectedExpression(
                    name=confidence_interval_column.alias,
                    expression=confidence_interval_column,
                )
            )

        average_sample_rate_column = get_average_sample_rate_column(
            column.conditional_aggregation,
            attribute_key_to_expression_for(request_meta.trace_item_type),
        )
        context_columns.append(
            SelectedExpression(
                name=average_sample_rate_column.alias,
                expression=average_sample_rate_column,
            )
        )

        count_column = get_count_column(
            column.conditional_aggregation,
            attribute_key_to_expression_for(request_meta.trace_item_type),
        )
        context_columns.append(SelectedExpression(name=count_column.alias, expression=count_column))
        return context_columns
    return []


def _formula_to_expression(formula: Column.BinaryFormula, request_meta: RequestMeta) -> Expression:
    left_expr = _column_to_expression(formula.left, request_meta)
    right_expr = _column_to_expression(formula.right, request_meta)

    # Get the default value if specified
    default_value: float | int | None = None
    match formula.WhichOneof("default_value"):
        case "default_value_double":
            default_value = formula.default_value_double
        case "default_value_int64":
            default_value = formula.default_value_int64
        case None:
            pass
        case default:
            raise BadSnubaRPCRequestException(
                f"Unknown default_value in formula. Expected default_value_double or default_value_int64 but got {default}"
            )

    # For division operations with a default value, protect against NULL/zero divisors
    # This handles cases like count / ((now - min(timestamp)) / 3600) where the divisor
    # may be NULL (if min(timestamp) is NULL) or zero
    if formula.op == Column.BinaryFormula.OP_DIVIDE and default_value is not None:
        # if(right IS NULL OR right = 0, default, left / right)
        return if_cond(
            or_cond(f.isNull(right_expr), f.equals(right_expr, literal(0))),
            literal(default_value),
            f.divide(left_expr, right_expr),
        )

    formula_expr = COLUMN_OP_TO_EXPR[formula.op](left_expr, right_expr)

    if default_value is not None:
        return f.coalesce(formula_expr, default_value)

    return formula_expr


def _conditional_formula_to_expression(
    conditional_formula: Any,
    request_meta: RequestMeta,
) -> Expression:
    """
    Converts a ConditionalFormula proto to a ClickHouse if(condition, match, default) expression.
    The condition can compare aggregates (e.g., if(min(ts) < X, rate1, rate2)).
    """
    condition = conditional_formula.condition
    left_expr = _column_to_expression(condition.left, request_meta)
    right_expr = _column_to_expression(condition.right, request_meta)

    if condition.op not in FORMULA_CONDITION_OP_TO_EXPR:
        raise BadSnubaRPCRequestException(
            f"Unsupported comparison operator in ConditionalFormula: {condition.op}"
        )

    comparison_expr = FORMULA_CONDITION_OP_TO_EXPR[condition.op](left_expr, right_expr)
    # 'match' is the value when condition is true, 'default' is when false
    # Note: 'match' is a Python keyword in 3.10+, but protobuf accesses it as an attribute
    match_expr = _column_to_expression(conditional_formula.match, request_meta)
    default_expr = _column_to_expression(conditional_formula.default, request_meta)

    return if_cond(comparison_expr, match_expr, default_expr)


def _column_to_expression(column: Column, request_meta: RequestMeta) -> Expression:
    """
    Given a column protobuf object, translates it into a Expression object and returns it.
    """
    if column.HasField("key"):
        return attribute_key_to_expression(column.key, request_meta.trace_item_type)
    if column.HasField("conditional_aggregation"):
        function_expr = aggregation_to_expression(
            column.conditional_aggregation,
            attribute_key_to_expression_for(request_meta.trace_item_type),
            use_sampling_factor(request_meta),
        )
        match column.conditional_aggregation.WhichOneof("default_value"):
            case None:
                pass
            case "default_value_double":
                function_expr = f.coalesce(
                    replace(function_expr, alias=None),
                    column.conditional_aggregation.default_value_double,
                )
            case "default_value_int64":
                function_expr = f.coalesce(
                    replace(function_expr, alias=None),
                    column.conditional_aggregation.default_value_int64,
                )
            case default:
                raise BadSnubaRPCRequestException(
                    f"Unknown default_value in formula. Expected default_value_double or default_value_int64 but got {default}"
                )
        # aggregation label may not be set and the column label takes priority anyways.
        function_expr = replace(function_expr, alias=column.label)
        return function_expr
    if column.HasField("formula"):
        formula_expr = _formula_to_expression(column.formula, request_meta)
        formula_expr = replace(formula_expr, alias=column.label)
        return formula_expr
    if column.HasField("conditional_formula"):
        conditional_expr = _conditional_formula_to_expression(
            column.conditional_formula,
            request_meta,
        )
        conditional_expr = replace(conditional_expr, alias=column.label)
        return conditional_expr
    if column.HasField("literal"):
        return literal(column.literal.val_double)
    raise BadSnubaRPCRequestException(
        "Column is not one of: aggregate, attribute key, formula, or conditional_formula"
    )


def _reads_typed_array_columns(column: Column) -> bool:
    """True if ``column`` is the deprecated untyped ``TYPE_ARRAY``, which has no element
    type and so is read as four typed sub-columns merged back in ``convert_results``.
    Element-typed array keys (TYPE_ARRAY_STRING/INT/DOUBLE/BOOL) read their single column
    directly through ``attribute_key_to_expression``, like scalars."""
    return column.HasField("key") and column.key.type == AttributeKey.Type.TYPE_ARRAY


def _array_subcolumn_selected_expressions(column: Column) -> list[SelectedExpression]:
    """Four native typed sub-columns for a deprecated untyped ``TYPE_ARRAY`` column, named
    ``"<label>.<col>"`` so ``convert_results`` merges them back into ``column.label``."""
    return [
        SelectedExpression(
            name=typed_array_select_subcolumn_name(column.label, typed_col),
            expression=expression,
        )
        for typed_col, expression in zip(
            TYPED_ARRAY_MAP_COLUMNS,
            type_array_typed_columns_select_expressions(column.key),
            strict=True,
        )
    ]


def _get_offset_from_page_token(page_token: PageToken | None) -> int:
    if page_token is None:
        return 0
    if page_token.WhichOneof("value") == "offset":
        return page_token.offset
    return 0


def build_query(
    request: TraceItemTableRequest,
    time_window: TimeWindow | None = None,
    sampling_tier: Tier | None = None,
    timer: Timer | None = None,
) -> Query:
    entity = Entity(
        key=EntityKey("eap_items"),
        schema=get_entity(EntityKey("eap_items")).get_data_model(),
        sample=None,
    )

    selected_columns = []
    for column in request.columns:
        # The key_col expression alias may differ from the column label. That is okay
        # the attribute key name is used in the groupby, the column label is just the name of
        # the returned attribute value
        if _reads_typed_array_columns(column):
            # Deprecated untyped TYPE_ARRAY: read as four typed sub-columns, merged back
            # by convert_results (element-typed array keys read one column, like scalars).
            selected_columns.extend(_array_subcolumn_selected_expressions(column))
        else:
            selected_columns.append(
                SelectedExpression(
                    name=column.label,
                    expression=_column_to_expression(column, request.meta),
                )
            )
        selected_columns.extend(_get_reliability_context_columns(column, request.meta))

    item_type_conds = [f.equals(snuba_column("item_type"), request.meta.trace_item_type)]

    # Handle cross item queries by first getting trace IDs
    additional_conditions: list[Expression] = []
    if request.trace_filters and timer is not None and sampling_tier is not None:
        trace_ids_sql, _ = get_trace_ids_sql_for_cross_item_query(
            request, request.meta, list(request.trace_filters), sampling_tier, timer
        )
        additional_conditions.append(trace_id_in_subquery_condition(trace_ids_sql))
    if time_window is not None:
        additional_conditions.append(
            timestamp_in_range_condition(
                time_window.start_timestamp.seconds,
                time_window.end_timestamp.seconds,
            )
        )
    page_token_filter = FlexibleTimeWindowPageWithFilters(request.page_token).get_filters()

    if page_token_filter:
        additional_conditions.append(page_token_filter)

    groupby = [
        _groupby_order_by_expression(attr_key, request.meta.trace_item_type)
        for attr_key in request.group_by
    ]

    res = Query(
        from_clause=entity,
        selected_columns=selected_columns,
        condition=base_conditions_and(
            request.meta,
            trace_item_filters_to_expression(
                request.meta.trace_item_type,
                request.filter,
                attribute_key_to_expression_for(request.meta.trace_item_type),
                start_timestamp=request.meta.start_timestamp,
            ),
            valid_sampling_factor_conditions(),
            *item_type_conds,
            *additional_conditions,
        ),
        order_by=_convert_order_by(
            groupby,
            request.order_by,
            request.meta,
        ),
        limitby=_convert_limit_by(request.limit_by, selected_columns, request.meta.trace_item_type),
        groupby=groupby,
        # Only support offset page tokens for now
        offset=_get_offset_from_page_token(request.page_token),
        # protobuf sets limit to 0 by default if it is not set,
        # give it a default value that will actually return data
        # we add 1 to the limit to know if there are more rows to fetch
        limit=(request.limit if request.limit > 0 else _DEFAULT_ROW_LIMIT) + 1,
        having=(
            aggregation_filter_to_expression(request.aggregation_filter, request.meta)
            if request.HasField("aggregation_filter")
            else None
        ),
    )
    treeify_or_and_conditions(res)
    _apply_virtual_columns(res, request.virtual_column_contexts, request.meta.trace_item_type)
    add_existence_check_to_map_attribute_reads(res)
    # The transforms above (notably virtual-column rewriting) can re-apply aliases to
    # limit_by expressions; a LIMIT BY must stay alias-free unless the alias is declared
    # in the SELECT, so strip any aliases they reintroduced.
    limitby = res.get_limitby()
    if limitby is not None:
        res.set_limitby(
            LimitBy(
                limit=limitby.limit,
                columns=[_strip_aliases(column) for column in limitby.columns],
            )
        )
    return res


def _get_page_token(
    request: TraceItemTableRequest,
    response: list[TraceItemColumnValues],
    # amount of rows returned in the DB request (which can be one more than the limit)
    num_rows_returned: int,
    # time window of the original request without any adjustments by routing strategies
    original_time_window: TimeWindow,
    # time window of the current request after any adjustments by routing strategies
    time_window: TimeWindow | None,
) -> PageToken:
    num_rows_in_response = len(response[0].results) if response else 0
    if time_window is not None:
        if num_rows_returned > request.limit:
            # there are more rows in this window so we maintain the same time window and advance the offset
            return FlexibleTimeWindowPageWithFilters.create(
                request, time_window, response
            ).page_token
        if time_window.start_timestamp.seconds <= original_time_window.start_timestamp.seconds:
            # this is the last window because our start timestamp is the same as the original start timestamp
            # we tell the client that there is no more data to fetch
            return PageToken(end_pagination=True)
        # there are no more rows in this window so we return the next window
        # return the next window where the end timestamp is the start timestamp and the start timestamp is the original start timestamp
        # the routing strategy will properly truncate the time window of the next request
        return FlexibleTimeWindowPageWithFilters.create(
            request,
            TimeWindow(original_time_window.start_timestamp, time_window.start_timestamp),
            response,
        ).page_token
    return PageToken(offset=request.page_token.offset + num_rows_in_response)


def _build_snuba_request(
    request: TraceItemTableRequest,
    query_settings: HTTPQuerySettings,
    time_window: TimeWindow | None = None,
    sampling_tier: Tier | None = None,
    timer: Timer | None = None,
) -> SnubaRequest:
    if request.meta.trace_item_type == TraceItemType.TRACE_ITEM_TYPE_LOG:
        team = "ourlogs"
        feature = "ourlogs"
        parent_api = "ourlog_trace_item_table"
    else:
        team = "eap"
        feature = "eap"
        parent_api = "eap_span_samples"

    return SnubaRequest(
        id=uuid.UUID(request.meta.request_id),
        original_body=MessageToDict(request),
        query=build_query(request, time_window, sampling_tier, timer),
        query_settings=query_settings,
        attribution_info=AttributionInfo(
            referrer=request.meta.referrer,
            team=team,
            feature=feature,
            tenant_ids={
                "organization_id": request.meta.organization_id,
                "referrer": request.meta.referrer,
            },
            app_id=AppID("eap"),
            parent_api=parent_api,
        ),
    )


_GROUP_BY_DISALLOWED_COLUMNS = ["timestamp"]


def _apply_labels_to_columns(in_msg: TraceItemTableRequest) -> TraceItemTableRequest:
    def _apply_label_to_column(column: Column) -> None:
        if column.label != "" and column.label is not None:
            return

        if column.HasField("key"):
            column.label = column.key.name

        elif column.HasField("conditional_aggregation"):
            column.label = column.conditional_aggregation.label

    for column in in_msg.columns:
        _apply_label_to_column(column)

    for order_by in in_msg.order_by:
        _apply_label_to_column(order_by.column)

    return in_msg


def _validate_select_and_groupby(in_msg: TraceItemTableRequest) -> None:
    if not in_msg.columns:
        raise BadSnubaRPCRequestException("At least one column must be specified in the request")

    array_group_by_columns = [c.name for c in in_msg.group_by if c.type in ARRAY_TYPES]
    if array_group_by_columns:
        raise BadSnubaRPCRequestException(
            f"group_by is not supported on array attributes: {', '.join(array_group_by_columns)}"
        )

    non_aggregted_columns = {c.key.name for c in in_msg.columns if c.HasField("key")}
    grouped_by_columns = {c.name for c in in_msg.group_by}

    vis = ContainsAggregateVisitor()
    TraceItemTableRequestWrapper(in_msg).accept(vis)
    aggregation_present = vis.contains_aggregate

    if non_aggregted_columns != grouped_by_columns and aggregation_present:
        raise BadSnubaRPCRequestException(
            f"Non aggregated columns should be in group_by. non_aggregated_columns: {non_aggregted_columns}, grouped_by_columns: {grouped_by_columns}"
        )

    if not aggregation_present and grouped_by_columns:
        raise BadSnubaRPCRequestException("Aggregation is required when including group_by columns")

    disallowed_group_by_columns = [
        c.name for c in in_msg.group_by if c.name in _GROUP_BY_DISALLOWED_COLUMNS
    ]
    if disallowed_group_by_columns:
        raise BadSnubaRPCRequestException(
            f"Columns {', '.join(disallowed_group_by_columns)} are not permitted in group_by. The following columns are not allowed: {', '.join(_GROUP_BY_DISALLOWED_COLUMNS)}"
        )

    aggregations_visitor = GetColumnAggregationsVisitor()
    # Walk SELECT columns and HAVING (aggregation_filter) so FIRST/LAST validation
    # is consistent across both — TraceItemTableRequestWrapper covers both.
    TraceItemTableRequestWrapper(in_msg).accept(aggregations_visitor)

    aggregation_columns = aggregations_visitor.aggregations
    ordered_agg_columns = [
        c
        for c in aggregation_columns
        if c.aggregate in (Function.FUNCTION_FIRST, Function.FUNCTION_LAST)
    ]

    invalid_ranked_by = [
        c.label
        for c in aggregation_columns
        if c not in ordered_agg_columns and c.HasField("ranked_by")
    ]
    if invalid_ranked_by:
        raise BadSnubaRPCRequestException(
            f"ranked_by is only supported for FUNCTION_FIRST and FUNCTION_LAST: {invalid_ranked_by}"
        )

    ordered_without_ranked_by = [
        c.label for c in ordered_agg_columns if not c.HasField("ranked_by")
    ]
    if ordered_without_ranked_by:
        raise BadSnubaRPCRequestException(
            "FUNCTION_FIRST and FUNCTION_LAST require ranked_by to be set: "
            f"{ordered_without_ranked_by}"
        )

    ordered_with_default_value = [
        c.label for c in ordered_agg_columns if c.WhichOneof("default_value") is not None
    ]
    if ordered_with_default_value:
        raise BadSnubaRPCRequestException(
            "FUNCTION_FIRST and FUNCTION_LAST do not support default_value: "
            f"{ordered_with_default_value}"
        )


def _validate_order_by(in_msg: TraceItemTableRequest) -> None:
    array_order_by_columns = [
        ob.column.key.name
        for ob in in_msg.order_by
        if ob.column.HasField("key") and ob.column.key.type in ARRAY_TYPES
    ]
    if array_order_by_columns:
        raise BadSnubaRPCRequestException(
            f"order_by is not supported on array attributes: {', '.join(array_order_by_columns)}"
        )

    order_by_cols = {
        ob.column.label if ob.column.label else str(ob.column) for ob in in_msg.order_by
    }
    selected_columns = {c.label if c.label else str(c) for c in in_msg.columns}
    if not order_by_cols.issubset(selected_columns):
        raise BadSnubaRPCRequestException(
            f"Ordered by columns {sorted(order_by_cols)} not selected: {sorted(selected_columns)}"
        )


def _validate_limit_by(in_msg: TraceItemTableRequest) -> None:
    if not in_msg.HasField("limit_by"):
        return

    if (
        in_msg.meta.downsampled_storage_config.mode
        == DownsampledStorageConfig.MODE_HIGHEST_ACCURACY_FLEXTIME
    ):
        # flextime splits the scan across time windows and paginates per window, so a
        # LIMIT BY would apply per window rather than globally; the two can't be combined.
        raise BadSnubaRPCRequestException("limit_by is not supported with flextime routing")

    limit_by = in_msg.limit_by
    if not limit_by.columns:
        raise BadSnubaRPCRequestException("limit_by must specify at least one column")

    if limit_by.limit <= 0:
        raise BadSnubaRPCRequestException(
            f"limit_by.limit must be greater than 0, got {limit_by.limit}"
        )

    # A limit_by column is either a column key or the label of a selected column
    # (which may be a transformation). The proto cannot express an aggregation
    # directly, but a label can still point at a selected aggregate, so resolve
    # labels and reject aggregate/array targets.
    group_by_names = {c.name for c in in_msg.group_by}
    selected_by_label = {c.label: c for c in in_msg.columns if c.label}
    for limit_by_column in limit_by.columns:
        which = limit_by_column.WhichOneof("column")
        # `key` is the attribute this entry groups on, or None when it references a
        # selected non-key column (e.g. a formula).
        key: AttributeKey | None
        if which == "key":
            key = limit_by_column.key
            name = key.name
        elif which == "label":
            name = limit_by_column.label
            referenced = selected_by_label.get(name)
            if referenced is None:
                raise BadSnubaRPCRequestException(
                    f"limit_by column '{name}' is not a selected column"
                )
            # a label can reference a selected aggregate; ClickHouse cannot LIMIT BY
            # one (including aggregates nested in a formula), so reject it.
            wrapper = ColumnWrapper(referenced)
            wrapper.accept(AggregationToConditionalAggregationVisitor())
            contains_aggregate_visitor = ContainsAggregateVisitor()
            wrapper.accept(contains_aggregate_visitor)
            if contains_aggregate_visitor.contains_aggregate:
                raise BadSnubaRPCRequestException("limit_by does not support aggregations")
            key = referenced.key if referenced.HasField("key") else None
        else:
            raise BadSnubaRPCRequestException("limit_by column must specify a key or a label")

        # array attributes expand into typed sub-columns and cannot be grouped on,
        # same as order_by / group_by.
        if key is not None and key.type in ARRAY_TYPES:
            raise BadSnubaRPCRequestException(
                f"limit_by is not supported on array attributes: {key.name}"
            )

        # ClickHouse applies LIMIT BY after GROUP BY, so in an aggregation query a
        # limit_by entry must be one of the group_by columns; otherwise it is not
        # available post-aggregation. This rejects both ungrouped keys and non-key
        # columns (e.g. formulas). Non-aggregation queries (no group_by) are free.
        if group_by_names and (key is None or key.name not in group_by_names):
            raise BadSnubaRPCRequestException(f"limit_by column '{name}' must be in group_by")


def _transform_request(request: TraceItemTableRequest) -> TraceItemTableRequest:
    """
    This function is for initial processing and transformation of the request after recieving it.
    It is similar to the query processor step of the snql pipeline.
    """
    request = SparseAggregateAttributeTransformer(request).transform()
    # TODO: replace SetColumnLabelsVisitor with ValidateColumnLabelsVisitor currently blocked
    # by sentry integration tests
    SetColumnLabelsVisitor().visit(request)
    # SetAggregateLabelsVisitor should come after ValidateColumnLabelsVisitor because it
    # relies on the labels in the columns being set.
    SetAggregateLabelsVisitor().visit(request)
    NormalizeFormulaLabelsVisitor().visit(request)
    return request


def _enforce_flextime_routing_orders_by_timestamp_and_item_id(
    in_msg: TraceItemTableRequest,
) -> None:
    if (
        in_msg.meta.downsampled_storage_config.mode
        == DownsampledStorageConfig.MODE_HIGHEST_ACCURACY_FLEXTIME
    ):
        if not in_msg.order_by:
            raise BadSnubaRPCRequestException(
                "Order by clause is required when using flextime routing"
            )
        # assert that the first order by clause is `sentry.timestamp` and the last one is `sentry.item_id`
        if in_msg.order_by[0].column.key.name != "sentry.timestamp":
            raise BadSnubaRPCRequestException(
                "The first order by clause must be `sentry.timestamp` when using flextime routing"
            )
        if in_msg.order_by[-1].column.key.name != "sentry.item_id":
            raise BadSnubaRPCRequestException(
                "The last order by clause must be `sentry.item_id` when using flextime routing"
            )

        for order_by_clause in in_msg.order_by:
            if not order_by_clause.descending:
                raise BadSnubaRPCRequestException(
                    "Order by clauses must be descending when using flextime routing"
                )

        for column in in_msg.columns:
            column_type = column.WhichOneof("column")
            if column_type != "key":
                raise BadSnubaRPCRequestException(
                    "only key columns are supported when using flextime routing"
                )


class EndpointTraceItemTable(RPCEndpoint[TraceItemTableRequest, TraceItemTableResponse]):
    @classmethod
    def version(cls) -> str:
        return "v1"

    @classmethod
    def request_class(cls) -> type[TraceItemTableRequest]:
        return TraceItemTableRequest

    @classmethod
    def response_class(cls) -> type[TraceItemTableResponse]:
        return TraceItemTableResponse

    def _execute(self, in_msg: TraceItemTableRequest) -> TraceItemTableResponse:
        aggregation_to_conditional_aggregation_visitor = (
            AggregationToConditionalAggregationVisitor()
        )
        in_msg_wrapper = TraceItemTableRequestWrapper(in_msg)
        in_msg_wrapper.accept(aggregation_to_conditional_aggregation_visitor)

        in_msg = _apply_labels_to_columns(in_msg)
        _validate_select_and_groupby(in_msg)
        apply_value_filter_to_histogram_points(in_msg)
        _validate_order_by(in_msg)
        _validate_limit_by(in_msg)
        _enforce_flextime_routing_orders_by_timestamp_and_item_id(in_msg)

        RejectTimestampAsStringVisitor().visit(in_msg)
        if in_msg.meta.trace_item_type == TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED:
            raise BadSnubaRPCRequestException(
                "This endpoint requires meta.trace_item_type to be set (are you requesting spans? logs?)"
            )

        in_msg = _transform_request(in_msg)

        return self._query_trace_item_table(in_msg)

    def _query_trace_item_table(self, in_msg: TraceItemTableRequest) -> TraceItemTableResponse:
        routing_decision = self.routing_decision

        query_settings = HTTPQuerySettings(apply_default_subscriptable_mapping=False)
        if in_msg.meta.debug:
            query_settings.set_clickhouse_settings(
                {"send_logs_level": "trace", "log_profile_events": 1}
            )
        try:
            routing_decision.strategy.merge_clickhouse_settings(routing_decision, query_settings)
            apply_cross_item_outer_query_settings(
                query_settings, bool(in_msg.trace_filters), routing_decision.tier
            )
        except Exception as e:
            sentry_sdk.capture_message(f"Error merging clickhouse settings: {e}")
        original_time_window = TimeWindow(
            start_timestamp=in_msg.meta.start_timestamp, end_timestamp=in_msg.meta.end_timestamp
        )
        snuba_request = _build_snuba_request(
            in_msg, query_settings, routing_decision.time_window, routing_decision.tier, self._timer
        )
        res = run_query(
            dataset=PluggableDataset(name="eap", all_entities=[]),
            request=snuba_request,
            timer=self._timer,
        )
        routing_decision.routing_context.query_result = res
        # we added 1 to the limit to know if there are more rows to fetch
        # so we need to remove the last row. When limit_by is set the top-level
        # limit is unset (0), so fall back to the same default cap build_query
        # applied, otherwise the sentinel +1 row would leak into the response.
        effective_limit = in_msg.limit
        if effective_limit <= 0 and in_msg.HasField("limit_by"):
            effective_limit = _DEFAULT_ROW_LIMIT
        total_rows = len(res.result.get("data", []))
        data = iter(res.result.get("data", []))

        if effective_limit > 0 and total_rows > effective_limit:
            data = islice(data, effective_limit)
        column_values = convert_results(in_msg, data)
        response_meta = extract_response_meta(
            in_msg.meta.request_id,
            in_msg.meta.debug,
            [res],
            [self._timer],
        )
        return TraceItemTableResponse(
            column_values=column_values,
            page_token=_get_page_token(
                in_msg,
                column_values,
                total_rows,
                original_time_window,
                routing_decision.time_window,
            ),
            meta=response_meta,
            routing_hint=encode_routing_hint(query_settings.get_sampling_tier()),
        )
