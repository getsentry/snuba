import uuid

from google.protobuf.json_format import MessageToDict
from sentry_protos.snuba.v1.endpoint_trace_item_attributes_pb2 import (
    TraceItemAttributeValuesRequest,
    TraceItemAttributeValuesResponse,
)
from sentry_protos.snuba.v1.request_common_pb2 import PageToken
from sentry_protos.snuba.v1.trace_item_attribute_pb2 import AttributeKey, AttributeValue

from snuba.attribution.appid import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.datasets.entities.entity_key import EntityKey
from snuba.datasets.entities.factory import get_entity
from snuba.datasets.pluggable_dataset import PluggableDataset
from snuba.protos.common import (
    ATTRIBUTES_TO_COALESCE,
    NORMALIZED_COLUMNS_EAP_ITEMS,
    PROTO_ARRAY_TYPE_TO_COLUMN,
    PROTO_TYPE_TO_ATTRIBUTE_COLUMN,
)
from snuba.query import OrderBy, OrderByDirection, SelectedExpression
from snuba.query.composite import CompositeQuery
from snuba.query.conditions import combine_or_conditions
from snuba.query.data_source.simple import Entity, LogicalDataSource
from snuba.query.dsl import Functions as f
from snuba.query.dsl import column, map_key_exists
from snuba.query.expressions import Expression, FunctionCall
from snuba.query.logical import Query
from snuba.query.query_settings import HTTPQuerySettings
from snuba.request import Request as SnubaRequest
from snuba.web.query import run_query
from snuba.web.rpc import RPCEndpoint
from snuba.web.rpc.common.common import (
    add_existence_check_to_map_attribute_reads,
    as_datetime,
    attribute_key_to_expression,
    base_conditions_and,
    semver_sort_key,
    treeify_or_and_conditions,
)
from snuba.web.rpc.common.exceptions import BadSnubaRPCRequestException
from snuba.web.rpc.common.trace_item_table import get_converter_for_type
from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import (
    RoutingDecision,
)


def _map_key_names_for_existence_check(request_key: AttributeKey) -> list[str]:
    """Map key names that may hold values (canonical plus deprecated/alias names)."""
    names = [request_key.name]
    for alt in ATTRIBUTES_TO_COALESCE.get(request_key.name, ()):
        if alt not in names:
            names.append(alt)
    return names


def _build_conditions(request: TraceItemAttributeValuesRequest) -> Expression:
    attribute_key = attribute_key_to_expression(request.key, request.meta.trace_item_type)

    # Allows for all scalar/typed array types (doesn't include TYPE_ARRAY)
    attributes_column = PROTO_TYPE_TO_ATTRIBUTE_COLUMN.get(
        request.key.type
    ) or PROTO_ARRAY_TYPE_TO_COLUMN.get(request.key.type)
    if attributes_column is None:
        raise BadSnubaRPCRequestException(
            f"{AttributeKey.Type.Name(request.key.type)} attributes cannot be used; "
            "use a typed array type (e.g. TYPE_ARRAY_STRING)"
        )

    conditions: list[Expression] = []
    normalized_column = NORMALIZED_COLUMNS_EAP_ITEMS.get(request.key.name)
    if getattr(normalized_column, "is_attribute_backed", True):
        # Key existence via map_key_exists (has(mapKeys(col), key)); routed to the
        # right bucket for the bucketed string/float maps and left as-is for the
        # un-bucketed bool and array maps.
        conditions.append(
            combine_or_conditions(
                [
                    map_key_exists(column(attributes_column), name)
                    for name in _map_key_names_for_existence_check(request.key)
                ]
            )
        )
    if request.meta.trace_item_type:
        conditions.append(f.equals(column("item_type"), request.meta.trace_item_type))

    if request.value_substring_match:
        if request.key.type != AttributeKey.TYPE_STRING:
            raise BadSnubaRPCRequestException(
                "substring matches can only be used on string attributes"
            )
        conditions.append(
            f.like(
                attribute_key,
                f"%{request.value_substring_match}%",
            )
        )

    return base_conditions_and(request.meta, *conditions)


def _build_query(
    request: TraceItemAttributeValuesRequest,
) -> CompositeQuery[LogicalDataSource]:
    """Example query:


    SELECT attr_value, count(), max(timestamp) AS last_seen FROM
    (
        SELECT attributes_string_38['sentry.description'] as attr_value, timestamp
        FROM eap_items_1_dist
        WHERE
        has(attributes_string_38, cityHash64('sentry.description'))
        AND attributes_string_38['sentry.description'] LIKE '%django.middleware%'
        AND project_id = 1 AND organization_id=1 AND item_type=1
        AND less(timestamp, toDateTime(1741910400))
        AND greaterOrEquals(timestamp, toDateTime(1741651200))
        ORDER BY organization_id DESC, project_id DESC, item_type DESC, timestamp DESC
        LIMIT 10000
    ) GROUP BY attr_value ORDER BY count() DESC, attr_value ASC LIMIT 1000


    This query will match the 10000 most recent occurrences of an attribute value and then
    deduplicate them, this gives a large speedup to the query at the cost of ordering and
    paginating all values. `count()` and `last_seen` are therefore aggregates over that
    sample, not over every matching item.
    """
    if request.limit > 10000:
        raise BadSnubaRPCRequestException("Limit can be at most 10000")

    entity_key = EntityKey("eap_items")
    entity = Entity(
        key=entity_key,
        schema=get_entity(entity_key).get_data_model(),
        sample=None,
    )
    attr_value = attribute_key_to_expression(request.key, request.meta.trace_item_type)
    assert attr_value.alias
    inner_query = Query(
        from_clause=entity,
        selected_columns=[
            SelectedExpression(name=attr_value.alias, expression=attr_value),
            # Projected so the outer query can aggregate it into `last_seen`.
            SelectedExpression(name="timestamp", expression=column("timestamp")),
        ],
        condition=_build_conditions(request),
        # Order newest-first. ClickHouse reads in sort-key order when the ORDER BY is a
        # prefix of the table's sort key (optimize_read_in_order=1 is the default)
        order_by=[
            OrderBy(direction=OrderByDirection.DESC, expression=column(col))
            for col in ("organization_id", "project_id", "item_type", "timestamp")
        ],
        offset=0,
        limit=10000,
    )
    treeify_or_and_conditions(inner_query)
    add_existence_check_to_map_attribute_reads(inner_query)
    # Under SORT_SEMVER, tiebreak equally-frequent values by the semver key
    # instead of lexicographically (count() stays the primary ordering). Only
    # string values: semver_sort_key uses string functions, so every other type
    # enumerable here keeps plain ordering, like `_convert_order_by`'s guard in
    # `endpoint_trace_item_table`.
    if (
        request.order_by.sort == TraceItemAttributeValuesRequest.OrderBy.SORT_SEMVER
        and request.key.type == AttributeKey.TYPE_STRING
    ):
        value_order_expression: Expression = semver_sort_key(column("attr_value"))
    else:
        value_order_expression = column("attr_value")

    res = CompositeQuery(
        from_clause=inner_query,
        selected_columns=[
            SelectedExpression(
                name="attr_value",
                expression=column(attr_value.alias, alias="attr_value"),
            ),
            SelectedExpression(
                name="count()",
                expression=FunctionCall(
                    alias="count()",
                    function_name="count",
                    parameters=(),
                ),
            ),
            SelectedExpression(
                name="last_seen",
                expression=f.max(column("timestamp"), alias="last_seen"),
            ),
        ],
        order_by=[
            OrderBy(direction=OrderByDirection.DESC, expression=column("count()")),
            OrderBy(direction=OrderByDirection.ASC, expression=value_order_expression),
        ],
        groupby=[column("attr_value")],
        limit=request.limit,
        offset=(request.page_token.offset if request.page_token.HasField("offset") else 0),
    )
    return res


def _build_snuba_request(
    request: TraceItemAttributeValuesRequest,
    routing_decision: RoutingDecision,
) -> SnubaRequest:
    settings = HTTPQuerySettings()
    settings.set_sampling_tier(routing_decision.tier)
    return SnubaRequest(
        id=uuid.uuid4(),
        original_body=MessageToDict(request),
        query=_build_query(request),
        query_settings=settings,
        attribution_info=AttributionInfo(
            referrer=request.meta.referrer,
            team="eap",
            feature="eap",
            tenant_ids={
                "organization_id": request.meta.organization_id,
                "referrer": request.meta.referrer,
            },
            app_id=AppID("eap"),
            parent_api="trace_item_values",
        ),
    )


class AttributeValuesRequest(
    RPCEndpoint[TraceItemAttributeValuesRequest, TraceItemAttributeValuesResponse]
):
    @classmethod
    def version(cls) -> str:
        return "v1"

    @classmethod
    def request_class(cls) -> type[TraceItemAttributeValuesRequest]:
        return TraceItemAttributeValuesRequest

    @classmethod
    def response_class(cls) -> type[TraceItemAttributeValuesResponse]:
        return TraceItemAttributeValuesResponse

    def _execute(self, in_msg: TraceItemAttributeValuesRequest) -> TraceItemAttributeValuesResponse:
        # if for some reason the item_id is the key, we can just return the value
        # item ids are unique
        if in_msg.key.name == "sentry.item_id" and in_msg.value_substring_match:
            return TraceItemAttributeValuesResponse(
                values=[in_msg.value_substring_match],
                counts=[1],
                value_data=[
                    TraceItemAttributeValuesResponse.ValueData(
                        value=AttributeValue(val_str=in_msg.value_substring_match),
                        count=1,
                    )
                ],
                page_token=None,
            )
        in_msg.limit = in_msg.limit or 1000
        snuba_request = _build_snuba_request(in_msg, self.routing_decision)
        res = run_query(
            dataset=PluggableDataset(name="eap", all_entities=[]),
            request=snuba_request,
            timer=self._timer,
        )
        # `value_data` carries every value as a typed AttributeValue, so it is populated
        # for all supported types. The deprecated `values`/`counts` fields only carry
        # strings and stay exactly as they were: booleans are serialized to the lowercase
        # "true"/"false" form.
        is_boolean = in_msg.key.type == AttributeKey.TYPE_BOOLEAN
        has_string_form = in_msg.key.type in (
            AttributeKey.TYPE_STRING,
            AttributeKey.TYPE_BOOLEAN,
        )
        to_attribute_value = get_converter_for_type(in_msg.key.type)

        values: list[str] = []
        counts: list[int] = []
        value_data: list[TraceItemAttributeValuesResponse.ValueData] = []
        for row in res.result.get("data", []):
            value = row["attr_value"]
            count = row.get("count()", 0)
            data_point = TraceItemAttributeValuesResponse.ValueData(
                value=to_attribute_value(value),
                count=count,
            )

            last_seen = row.get("last_seen")
            if last_seen is not None:
                data_point.last_seen.FromDatetime(as_datetime(last_seen))
            value_data.append(data_point)

            if has_string_form:
                # deprecated values/counts for backwards compatibility for strings/bools
                values.append(str(bool(value)).lower() if is_boolean else value)
                counts.append(count)

        if len(value_data) == 0:
            return TraceItemAttributeValuesResponse(
                values=values,
                counts=counts,
                value_data=value_data,
                page_token=None,
            )
        return TraceItemAttributeValuesResponse(
            values=values,
            counts=counts,
            value_data=value_data,
            page_token=(
                PageToken(
                    offset=(in_msg.page_token.offset if in_msg.page_token.HasField("offset") else 0)
                    + len(value_data)
                )
            ),
        )
