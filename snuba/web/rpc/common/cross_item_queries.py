import uuid

from google.protobuf.json_format import MessageToDict
from proto import Message  # type: ignore[import-untyped]
from sentry_protos.snuba.v1.attribute_conditional_aggregation_pb2 import (
    AttributeConditionalAggregation,
)
from sentry_protos.snuba.v1.endpoint_get_traces_pb2 import GetTracesRequest
from sentry_protos.snuba.v1.request_common_pb2 import (
    JoinAggregationComparisonFilter,
    JoinAggregationFilter,
    RequestMeta,
    TraceItemFilterWithType,
    TraceItemType,
)
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import AttributeKey

from snuba.attribution.appid import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.datasets.entities.entity_key import EntityKey
from snuba.datasets.entities.factory import get_entity
from snuba.datasets.pluggable_dataset import PluggableDataset
from snuba.datasets.session_last_state import TRACE_ITEM_TYPE_USER_SESSION_STATE
from snuba.downsampled_storage_tiers import Tier
from snuba.query import OrderBy, OrderByDirection, SelectedExpression
from snuba.query.data_source.simple import Entity
from snuba.query.dsl import Functions as f
from snuba.query.dsl import and_cond, column, literal, or_cond
from snuba.query.expressions import DangerousRawSQL, Expression
from snuba.query.logical import Query
from snuba.query.query_settings import HTTPQuerySettings
from snuba.request import Request as SnubaRequest
from snuba.state.sentry_options import get_option
from snuba.utils.hashes import fnv_1a
from snuba.utils.metrics.timer import Timer
from snuba.web import QueryResult
from snuba.web.query import run_query
from snuba.web.rpc.common.aggregation import aggregation_to_expression
from snuba.web.rpc.common.common import (
    attribute_key_to_expression,
    base_conditions_and,
    trace_item_filters_to_expression,
    treeify_or_and_conditions,
    use_sampling_factor,
)
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException

# 50 million trace ids * 16 bytes per id = a limit of 1gigabyte memory usage per cross item query
# most queries do not hit this number this is just an upper bound
_TRACE_LIMIT = 50_000_000

# ``distributed_product_mode='local'`` pushes the cross-item ``trace_id IN (subquery)``
# join down to the local storage nodes. Because eap_items is sharded by ``trace_id``,
# running the join locally on each shard lets ClickHouse use the ``trace_id``
# bloom-filter index to skip scanning large amounts of data, instead of materializing
# a temporary table of trace ids on the distributed (query) node. See EAP-377.
CROSS_ITEM_DISTRIBUTED_PRODUCT_MODE = "local"


def use_local_join_for_cross_item_queries() -> bool:
    """Whether cross-item queries should push the ``trace_id`` join down to the local
    storage nodes via ``distributed_product_mode='local'`` (see EAP-377).

    The bare-``trace_id`` predicate (see :func:`trace_id_in_subquery_condition`) is always
    applied — it only makes the bloom-filter index usable. This flag additionally runs the
    ``IN (subquery)`` join locally on each shard rather than as a distributed join. Gated
    so it can be rolled out and rolled back without a deploy.
    """
    return bool(get_option("use_local_join_for_cross_item_queries", False))


def apply_cross_item_outer_query_settings(
    query_settings: HTTPQuerySettings,
    has_trace_filters: bool,
    sampling_tier: Tier,
) -> None:
    """Apply the ClickHouse settings for the outer query of a (potentially) cross-item
    query. Shared by all EAP endpoints so the logic lives in one place.

    For cross-item queries (``has_trace_filters``):
    - skip sampling on the outer query when ``cross_item_queries_no_sample_outer`` is set —
      the inner trace-ids query is sampled, the outer one should not be;
    - when the local-join optimization is enabled, set ``distributed_product_mode='local'``
      so the ``trace_id`` join runs locally on each shard (see EAP-377).

    For non-cross-item queries, the sampling tier is applied as usual.
    """
    cross_item_queries_no_sample_outer = get_option("cross_item_queries_no_sample_outer", True)
    if not (has_trace_filters and cross_item_queries_no_sample_outer):
        query_settings.set_sampling_tier(sampling_tier)
    if has_trace_filters and use_local_join_for_cross_item_queries():
        query_settings.push_clickhouse_setting(
            "distributed_product_mode", CROSS_ITEM_DISTRIBUTED_PRODUCT_MODE
        )


def trace_id_in_subquery_condition(trace_ids_sql: str) -> DangerousRawSQL:
    """Build a ``trace_id IN (<subquery>)`` predicate as raw SQL.

    The ``trace_id`` column must stay *bare* for the ``bf_trace_id`` bloom-filter skip
    index to prune granules. ``UUIDColumnProcessor`` only keeps ``trace_id`` bare for
    ``=``/``IN`` comparisons against literal values; it does not recognize an
    ``IN (subquery)`` term, so it would otherwise wrap the column in
    ``replaceAll(toString(trace_id), '-', '')``, defeating the index. Emitting the whole
    predicate as ``DangerousRawSQL`` bypasses that rewrite so the column reads bare.

    The subquery built by :func:`get_trace_ids_sql_for_cross_item_query` projects
    ``trace_id`` as a real ``UUID`` (it is not wrapped in the dash-stripping expression),
    so the ``IN`` set matches the column type.
    """
    return DangerousRawSQL(None, f"trace_id IN ({trace_ids_sql})")


# A filter with JOIN_KEY_UNSPECIFIED joins on the trace, except when sessions are requested:
# a session's trace_id is its session id, so there it joins on the session for session
# filters and on the user for any other.
SESSION_ITEM_TYPES = frozenset(
    {TraceItemType.TRACE_ITEM_TYPE_USER_SESSION, TRACE_ITEM_TYPE_USER_SESSION_STATE}
)
JoinKey = TraceItemFilterWithType.JoinKey
_JOIN_KEYS = frozenset({JoinKey.JOIN_KEY_TRACE, JoinKey.JOIN_KEY_SESSION, JoinKey.JOIN_KEY_USER})
_USER_ATTRIBUTE_BY_ITEM_TYPE: dict[int, str] = {TraceItemType.TRACE_ITEM_TYPE_OCCURRENCE: "user_id"}
_USER_ATTRIBUTE = "user.id"
_NUM_ATTRIBUTE_BUCKETS = 40
_NIL_UUID = "toUUID('00000000-0000-0000-0000-000000000000')"

_JOIN_AGGREGATION_OP_TO_EXPR = {
    JoinAggregationComparisonFilter.OP_LESS_THAN: f.less,
    JoinAggregationComparisonFilter.OP_GREATER_THAN: f.greater,
    JoinAggregationComparisonFilter.OP_LESS_THAN_OR_EQUALS: f.lessOrEquals,
    JoinAggregationComparisonFilter.OP_GREATER_THAN_OR_EQUALS: f.greaterOrEquals,
    JoinAggregationComparisonFilter.OP_EQUALS: f.equals,
    JoinAggregationComparisonFilter.OP_NOT_EQUALS: f.notEquals,
}


def default_join_key(
    requested_item_type: TraceItemType.ValueType, filter_item_type: TraceItemType.ValueType
) -> JoinKey.ValueType:
    if requested_item_type not in SESSION_ITEM_TYPES:
        return JoinKey.JOIN_KEY_TRACE
    if filter_item_type in SESSION_ITEM_TYPES:
        return JoinKey.JOIN_KEY_SESSION
    return JoinKey.JOIN_KEY_USER


def effective_join_key(
    requested_item_type: TraceItemType.ValueType, trace_filter: TraceItemFilterWithType
) -> JoinKey.ValueType:
    if trace_filter.join_key == JoinKey.JOIN_KEY_UNSPECIFIED:
        return default_join_key(requested_item_type, trace_filter.item_type)
    if trace_filter.join_key not in _JOIN_KEYS:
        raise BadSnubaRPCRequestException(f"Unknown join_key: {trace_filter.join_key}")
    return trace_filter.join_key


def _user_attribute_name(item_type: int) -> str:
    return _USER_ATTRIBUTE_BY_ITEM_TYPE.get(item_type, _USER_ATTRIBUTE)


def _user_expression() -> Expression:
    default = attribute_key_to_expression(
        AttributeKey(name=_USER_ATTRIBUTE, type=AttributeKey.Type.TYPE_STRING)
    )
    branches: list[Expression] = []
    for item_type, name in _USER_ATTRIBUTE_BY_ITEM_TYPE.items():
        branches.append(f.equals(column("item_type"), item_type))
        branches.append(
            attribute_key_to_expression(AttributeKey(name=name, type=AttributeKey.Type.TYPE_STRING))
        )
    return f.ifNull(f.multiIf(*branches, default), literal(""))


def user_id_in_subquery_condition(user_ids_sql: str, requested_item_type: int) -> DangerousRawSQL:
    name = _user_attribute_name(requested_item_type)
    bucket = fnv_1a(name.encode("utf-8")) % _NUM_ATTRIBUTE_BUCKETS
    return DangerousRawSQL(None, f"attributes_string_{bucket}['{name}'] IN ({user_ids_sql})")


def session_id_in_subquery_condition(session_ids_sql: str) -> DangerousRawSQL:
    return DangerousRawSQL(None, f"session_id IN ({session_ids_sql})")


def join_aggregation_filter_to_expression(
    agg_filter: JoinAggregationFilter, request_meta: RequestMeta
) -> Expression:
    match agg_filter.WhichOneof("value"):
        case "comparison_filter":
            comparison = agg_filter.comparison_filter
            op_expr = _JOIN_AGGREGATION_OP_TO_EXPR.get(comparison.op)
            if op_expr is None:
                raise BadSnubaRPCRequestException(
                    "Unsupported join aggregation filter op: "
                    f"{JoinAggregationComparisonFilter.Op.Name(comparison.op)}"
                )
            if not comparison.HasField("aggregation"):
                raise BadSnubaRPCRequestException("Join aggregation filter needs an aggregation")
            aggregation = comparison.aggregation
            conditional = AttributeConditionalAggregation(
                aggregate=aggregation.aggregate,
                key=aggregation.key,
                extrapolation_mode=aggregation.extrapolation_mode,
            )
            return op_expr(
                aggregation_to_expression(
                    conditional, attribute_key_to_expression, use_sampling_factor(request_meta)
                ),
                literal(comparison.val),
            )
        case "and_filter" | "or_filter" as which:
            filters = getattr(agg_filter, which).filters
            if not filters:
                raise BadSnubaRPCRequestException(
                    f"Join aggregation {which} needs at least one filter"
                )
            expressions = [join_aggregation_filter_to_expression(x, request_meta) for x in filters]
            if len(expressions) == 1:
                return expressions[0]
            return (and_cond if which == "and_filter" else or_cond)(*expressions)
        case _:
            raise BadSnubaRPCRequestException("Join aggregation filter has no condition set")


def cross_item_condition(
    original_request: Message,
    request_meta: RequestMeta,
    trace_filters: list[TraceItemFilterWithType],
    sampling_tier: Tier,
    timer: Timer,
) -> Expression:
    """One subquery per join key. A filter with an `aggregation_filter` gets its own, so its
    aggregates are over its own matching items."""
    if not trace_filters:
        raise BadSnubaRPCRequestException("A cross-item condition needs at least one filter")
    requested = request_meta.trace_item_type
    shared: dict[int, list[TraceItemFilterWithType]] = {}
    aggregated: list[tuple[int, TraceItemFilterWithType]] = []
    for trace_filter in trace_filters:
        key = effective_join_key(requested, trace_filter)
        if trace_filter.HasField("aggregation_filter"):
            aggregated.append((key, trace_filter))
        else:
            shared.setdefault(key, []).append(trace_filter)

    def subquery_condition(
        key: int, filters: list[TraceItemFilterWithType], having: Expression | None
    ) -> Expression:
        join_on: dict[int, str | None] = {
            JoinKey.JOIN_KEY_TRACE: None,
            JoinKey.JOIN_KEY_SESSION: "session",
            JoinKey.JOIN_KEY_USER: "user",
        }
        sql, _ = get_trace_ids_sql_for_cross_item_query(
            original_request,
            request_meta,
            filters,
            sampling_tier,
            timer,
            join_on=join_on[key],
            having=having,
        )
        if key == JoinKey.JOIN_KEY_SESSION:
            return session_id_in_subquery_condition(sql)
        if key == JoinKey.JOIN_KEY_USER:
            return user_id_in_subquery_condition(sql, requested)
        return trace_id_in_subquery_condition(sql)

    conditions: list[Expression] = []
    for shared_key in (JoinKey.JOIN_KEY_TRACE, JoinKey.JOIN_KEY_SESSION, JoinKey.JOIN_KEY_USER):
        if shared_key in shared:
            conditions.append(subquery_condition(shared_key, shared[shared_key], None))
    for aggregated_key, trace_filter in aggregated:
        conditions.append(
            subquery_condition(
                aggregated_key,
                [trace_filter],
                join_aggregation_filter_to_expression(
                    trace_filter.aggregation_filter, request_meta
                ),
            )
        )
    return conditions[0] if len(conditions) == 1 else and_cond(*conditions)


def convert_trace_filters_to_trace_item_filter_with_type(
    trace_filters: list[GetTracesRequest.TraceFilter],
) -> list[TraceItemFilterWithType]:
    return [
        TraceItemFilterWithType(item_type=trace_filter.item_type, filter=trace_filter.filter)
        for trace_filter in trace_filters
    ]


def get_trace_ids_sql_for_cross_item_query(
    original_request: Message,
    request_meta: RequestMeta,
    trace_filters: list[TraceItemFilterWithType],
    sampling_tier: Tier,
    timer: Timer,
    limit: int | None = None,
    join_on: str | None = None,
    having: Expression | None = None,
) -> tuple[str, QueryResult]:
    """
    Returns the SQL query string and query result for getting trace IDs matching the given filters.
    This allows the query to be used as a subquery in subsequent queries.

    This function builds the same query as get_trace_ids_for_cross_item_query() but
    returns the SQL string instead of executing it. Uses dry_run mode to get the SQL
    without actually querying ClickHouse.

    With `join_on` ("user" or "session") it selects user or session ids instead. `having` is
    an extra HAVING condition.

    Returns:
        tuple: (sql_string, query_result) where query_result contains metadata like sampling_tier
    """
    # filter_expressions feed the WHERE or_cond (keep the prepared IN-sets for
    # partition/primary-key pruning); having_filter_expressions feed the HAVING countIf
    # (a SELECT-clause aggregate), where the membership must be has(array, x) so its
    # result-block column name is stable across mixed-version ClickHouse nodes
    # (membership_as_has, see common._in_or_has).
    filter_expressions = []
    having_filter_expressions = []
    if trace_filters:
        converted_trace_filters = list(trace_filters)
        if isinstance(trace_filters[0], GetTracesRequest.TraceFilter):
            converted_trace_filters = [
                TraceItemFilterWithType(
                    item_type=trace_filter.item_type, filter=trace_filter.filter
                )
                for trace_filter in trace_filters
            ]

        for trace_filter in converted_trace_filters:
            item_type_cond = f.equals(column("item_type"), trace_filter.item_type)
            filter_expressions.append(
                and_cond(
                    item_type_cond,
                    trace_item_filters_to_expression(
                        trace_filter.item_type,
                        trace_filter.filter,
                        attribute_key_to_expression,
                        start_timestamp=request_meta.start_timestamp,
                    ),
                )
            )
            having_filter_expressions.append(
                and_cond(
                    item_type_cond,
                    trace_item_filters_to_expression(
                        trace_filter.item_type,
                        trace_filter.filter,
                        attribute_key_to_expression,
                        membership_as_has=True,
                        start_timestamp=request_meta.start_timestamp,
                    ),
                )
            )

    if len(filter_expressions) > 1:
        trace_item_filters_and_expression = and_cond(
            *[f.greater(f.countIf(expression), 0) for expression in having_filter_expressions]
        )
        trace_item_filters_or_expression = or_cond(*filter_expressions)
    elif len(filter_expressions) == 1:
        trace_item_filters_and_expression = None
        trace_item_filters_or_expression = filter_expressions[0]
    else:
        trace_item_filters_and_expression = None
        trace_item_filters_or_expression = None
    having_expression: Expression | None = trace_item_filters_and_expression
    if having is not None:
        having_expression = (
            having if having_expression is None else and_cond(having_expression, having)
        )

    entity = Entity(
        key=EntityKey("eap_items"),
        schema=get_entity(EntityKey("eap_items")).get_data_model(),
        sample=None,
    )
    if join_on is not None:
        key: Expression = (
            _user_expression() if join_on == "user" else DangerousRawSQL(None, "session_id")
        )
        # Rows without a session carry the nil UUID and must not join each other.
        conditions: list[Expression] = (
            [f.notEquals(key, literal(""))]
            if join_on == "user"
            else [DangerousRawSQL(None, f"session_id != {_NIL_UUID}")]
        )
        if trace_item_filters_or_expression is not None:
            conditions.append(trace_item_filters_or_expression)
        join_query = Query(
            from_clause=entity,
            selected_columns=[SelectedExpression(name="join_key", expression=key)],
            condition=base_conditions_and(request_meta, *conditions),
            groupby=[key],
            having=having_expression,
            limit=limit or get_option("trace_ids_cross_item_query_limit", _TRACE_LIMIT),
        )
        return _dry_run_sql(original_request, request_meta, join_query, sampling_tier, timer)

    query = Query(
        from_clause=entity,
        selected_columns=[
            SelectedExpression(
                name="trace_id",
                # Project (and group by) trace_id bare via DangerousRawSQL so it is not
                # rewritten to replaceAll(toString(trace_id), '-', '') by
                # UUIDColumnProcessor. This keeps the subquery output a real UUID, which
                # is what the outer `trace_id IN (...)` predicate compares against (see
                # trace_id_in_subquery_condition).
                expression=DangerousRawSQL(None, "trace_id"),
            )
        ],
        condition=base_conditions_and(
            request_meta,
            *[trace_item_filters_or_expression] if trace_item_filters_or_expression else [],
        ),
        groupby=[
            column("organization_id"),
            column("project_id"),
            DangerousRawSQL(None, "trace_id"),
        ],
        having=having_expression,
        order_by=[
            OrderBy(
                direction=OrderByDirection.DESC,
                expression=column("organization_id"),
            ),
            OrderBy(
                direction=OrderByDirection.DESC,
                expression=column("project_id"),
            ),
            OrderBy(
                direction=OrderByDirection.DESC,
                expression=f.max(column("timestamp")),
            ),
        ],
        limit=limit or get_option("trace_ids_cross_item_query_limit", _TRACE_LIMIT),
    )
    return _dry_run_sql(original_request, request_meta, query, sampling_tier, timer)


def _dry_run_sql(
    original_request: Message,
    request_meta: RequestMeta,
    query: Query,
    sampling_tier: Tier,
    timer: Timer,
) -> tuple[str, QueryResult]:
    treeify_or_and_conditions(query)

    # Use dry_run to get SQL without executing
    query_settings = HTTPQuerySettings(dry_run=True)
    query_settings.set_sampling_tier(sampling_tier)
    snuba_request = SnubaRequest(
        id=uuid.UUID(request_meta.request_id),
        original_body=MessageToDict(original_request),
        query=query,
        query_settings=query_settings,
        attribution_info=AttributionInfo(
            referrer=request_meta.referrer,
            team="eap",
            feature="eap",
            tenant_ids={
                "organization_id": request_meta.organization_id,
                "referrer": request_meta.referrer,
            },
            app_id=AppID("eap"),
            parent_api="eap_span_samples",
        ),
    )

    results = run_query(
        dataset=PluggableDataset(name="eap", all_entities=[]),
        request=snuba_request,
        timer=timer,
    )

    # Dry-run queries don't populate sampling_tier in stats, so add it manually
    # This is needed for _construct_meta_if_downsampled() to detect downsampled queries
    if "stats" not in results.extra:
        results.extra["stats"] = {}
    results.extra["stats"]["sampling_tier"] = sampling_tier

    # Return both SQL and query result (needed for sampling_tier metadata)
    return results.extra["sql"], results
