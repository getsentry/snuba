from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import sentry_sdk
from google.protobuf.json_format import MessageToDict
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.endpoint_get_traces_pb2 import GetTracesRequest
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import TraceItemTableRequest
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType

from snuba.attribution.appid import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.clickhouse.query import Expression
from snuba.configs.configuration import (
    CONFIGURABLE_COMPONENT_OVERRIDES_KEY,
    Configuration,
    ResourceIdentifier,
)
from snuba.datasets.entities.entity_key import EntityKey
from snuba.downsampled_storage_tiers import Tier
from snuba.query import SelectedExpression
from snuba.query.allocation_policies import (
    MAX_THRESHOLD,
    NO_SUGGESTION,
    NO_UNITS,
    AllocationPolicy,
    QueryResultOrError,
    QuotaAllowance,
)
from snuba.query.allocation_policies.bytes_scanned_policy import Enforce
from snuba.query.data_source.simple import Entity
from snuba.query.dsl import Functions as f
from snuba.query.dsl import and_cond, column, in_cond, literal, literals_array
from snuba.query.logical import Query
from snuba.query.query_settings import OutcomesQuerySettings
from snuba.request import Request as SnubaRequest
from snuba.state.retention import get_retention_days_config
from snuba.state.sentry_options import get_mapped_option, get_option
from snuba.utils.metrics.util import set_current_span_attributes

if TYPE_CHECKING:
    from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import RoutingContext

DEFAULT_MAX_ITEMS_BEFORE_DOWNSAMPLING = 1_000_000_000
DEFAULT_MIN_TIMERANGE_TO_QUERY_OUTCOMES = 3600 * 4
_TIER_BY_CONFIG_VALUE = {tier.value: tier for tier in Tier.valid_tiers()}


def _select_downgrade_level(
    ingested_items: int,
    max_items_before_downsampling: int,
    max_level: int = 4,
) -> int:
    level = 0
    while ingested_items > max_items_before_downsampling * 10**level:
        level += 1
        if level >= max_level:
            break
    return level


def _get_tier_from_downgrade_level(initial_tier: Tier, level: int) -> Tier:
    ladder = Tier.valid_tiers()
    idx = ladder.index(initial_tier)
    return ladder[min(idx + level, len(ladder) - 1)]


def _project_id_and_org_conditions(meta: RequestMeta) -> Expression:
    return and_cond(
        in_cond(
            column("project_id"),
            literals_array(
                alias=None,
                literals=[literal(pid) for pid in meta.project_ids],
            ),
        ),
        f.equals(column("org_id"), meta.organization_id),
    )


def _get_initial_tier(meta: RequestMeta) -> Tier:
    tier = _TIER_BY_CONFIG_VALUE.get(get_option("default_tier", 1), Tier.TIER_1)
    if meta.downsampled_storage_config.mode == DownsampledStorageConfig.MODE_LOW_PRIORITY:
        low_priority_tier = _TIER_BY_CONFIG_VALUE.get(
            get_option("low_priority_tier", 8), Tier.TIER_8
        )
        tier = max(tier, low_priority_tier)
    return tier


def _is_highest_accuracy_mode(meta: RequestMeta) -> bool:
    return (
        meta.HasField("downsampled_storage_config")
        and meta.downsampled_storage_config.mode == DownsampledStorageConfig.MODE_HIGHEST_ACCURACY
    )


def _is_flex_time_mode(meta: RequestMeta) -> bool:
    return (
        meta.HasField("downsampled_storage_config")
        and meta.downsampled_storage_config.mode
        == DownsampledStorageConfig.Mode.MODE_HIGHEST_ACCURACY_FLEXTIME
    )


def _use_daily(meta: RequestMeta) -> bool:
    from snuba.datasets.entities.storage_selectors.outcomes import (
        HOURLY_RETENTION_DAYS,
        hourly_retention_cutoff,
    )

    start = datetime.fromtimestamp(meta.start_timestamp.seconds, tz=UTC)
    end = datetime.fromtimestamp(meta.end_timestamp.seconds, tz=UTC)
    if end < start:
        return False
    return (end - start).days > HOURLY_RETENTION_DAYS or start < hourly_retention_cutoff()


class OutcomesTierPolicy(AllocationPolicy):
    """Selects an EAP sampling tier from ingested item counts in the outcomes table.

    Mimics OutcomesBasedRoutingStrategy for all non-flextime modes. Settings come
    from the allocation_policies.EAP match block, with a temporary dual-read
    fallback to legacy strategy options during rollout.
    """

    def __init__(
        self,
        storage_key: ResourceIdentifier,
        *,
        enforce: Enforce | str = Enforce.ALWAYS,
        max_items_before_downsampling: int | None = None,
        min_timerange_to_query_outcomes: int | None = None,
        thresholds: Mapping[str, Mapping[str, float]] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(storage_key, thresholds=thresholds, **kwargs)
        self._enforce = Enforce(enforce)
        self._max_items_before_downsampling = max_items_before_downsampling
        self._min_timerange_to_query_outcomes = min_timerange_to_query_outcomes

    def _additional_config_definitions(self) -> list[Configuration]:
        return []

    @property
    def is_enforced(self) -> bool:
        return self._enforce is not Enforce.NEVER

    @property
    def is_pardonable(self) -> bool:
        return self._enforce is Enforce.PARDON

    def _no_opinion(self, explanation: dict[str, Any] | None = None) -> QuotaAllowance:
        return QuotaAllowance(
            can_run=True,
            explanation=explanation or {},
            is_throttled=False,
            throttle_threshold=MAX_THRESHOLD,
            rejection_threshold=MAX_THRESHOLD,
            quota_used=0,
            quota_unit=NO_UNITS,
            suggestion=NO_SUGGESTION,
            tier=None,
            time_window=None,
        )

    def _resolve_max_items_before_downsampling(self, organization_id: int) -> int:
        if self._max_items_before_downsampling is not None:
            return self._max_items_before_downsampling

        # Temporary dual-read fallback during rollout; deleted once strategies are removed.
        legacy_key = (
            "eap_items.OutcomesBasedRoutingStrategy.max_items_before_downsampling"
            f"|organization_id:{organization_id}"
        )
        per_org_override = get_mapped_option(CONFIGURABLE_COMPONENT_OVERRIDES_KEY, legacy_key, 0)
        if isinstance(per_org_override, (int, float)) and int(per_org_override) > 0:
            return int(per_org_override)

        global_val = get_mapped_option(
            "storage_routing_max_items_before_downsampling",
            "OutcomesBasedRoutingStrategy",
            DEFAULT_MAX_ITEMS_BEFORE_DOWNSAMPLING,
        )
        return int(global_val) if global_val else DEFAULT_MAX_ITEMS_BEFORE_DOWNSAMPLING

    def _resolve_min_timerange_to_query_outcomes(self) -> int:
        if self._min_timerange_to_query_outcomes is not None:
            return self._min_timerange_to_query_outcomes

        # Temporary dual-read fallback during rollout; deleted once strategies are removed.
        val = get_mapped_option(
            "storage_routing_min_timerange_to_query_outcomes",
            "OutcomesBasedRoutingStrategy",
            DEFAULT_MIN_TIMERANGE_TO_QUERY_OUTCOMES,
        )
        return int(val) if val else DEFAULT_MIN_TIMERANGE_TO_QUERY_OUTCOMES

    def _get_item_types_in_query(
        self, routing_context: RoutingContext, meta: RequestMeta
    ) -> list[TraceItemType.ValueType]:
        in_msg = routing_context.in_msg
        item_types: set[TraceItemType.ValueType] = set()

        if isinstance(in_msg, (TraceItemTableRequest, TimeSeriesRequest)):
            if hasattr(in_msg, "trace_filters") and in_msg.trace_filters:
                for trace_filter in in_msg.trace_filters:
                    item_types.add(trace_filter.item_type)
        elif isinstance(in_msg, GetTracesRequest) and hasattr(in_msg, "filters") and in_msg.filters:
            for filter_item in in_msg.filters:
                item_types.add(filter_item.item_type)

        if not item_types and meta.trace_item_type != TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED:
            item_types.add(meta.trace_item_type)

        return list(item_types)

    def _get_ingested_items_for_timerange(
        self,
        routing_context: RoutingContext,
        meta: RequestMeta,
        explanation: dict[str, Any],
    ) -> int:
        # Function-local imports break circular imports with datasets, web.query, and web.rpc.__init__.
        from snuba.datasets.entities.factory import get_entity
        from snuba.datasets.pluggable_dataset import PluggableDataset
        from snuba.web.query import run_query
        from snuba.web.rpc.common.common import (
            timestamp_in_range_condition,
            treeify_or_and_conditions,
        )
        from snuba.web.rpc.storage_routing.routing_strategies.common import (
            ITEM_TYPE_TO_OUTCOME_CATEGORY,
            Outcome,
            num_items_from_outcomes_result,
        )

        entity = Entity(
            key=EntityKey("outcomes"),
            schema=get_entity(EntityKey("outcomes")).get_data_model(),
            sample=None,
        )
        query_settings = (
            OutcomesQuerySettings(use_daily=True) if _use_daily(meta) else OutcomesQuerySettings()
        )
        query = Query(
            from_clause=entity,
            selected_columns=[
                SelectedExpression(
                    name="num_items",
                    expression=f.sum(column("quantity"), alias="num_items"),
                )
            ],
            condition=and_cond(
                _project_id_and_org_conditions(meta),
                timestamp_in_range_condition(
                    meta.start_timestamp.seconds,
                    meta.end_timestamp.seconds,
                ),
                f.equals(column("outcome"), Outcome.ACCEPTED),
                in_cond(
                    column("category"),
                    f.array(
                        *[
                            ITEM_TYPE_TO_OUTCOME_CATEGORY.get(
                                trace_item_type,
                                ITEM_TYPE_TO_OUTCOME_CATEGORY[
                                    TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED
                                ],
                            )
                            for trace_item_type in self._get_item_types_in_query(
                                routing_context, meta
                            )
                        ]
                    ),
                ),
            ),
        )
        snuba_request = SnubaRequest(
            id=uuid.uuid4(),
            original_body=MessageToDict(routing_context.in_msg),
            query=query,
            query_settings=query_settings,
            attribution_info=AttributionInfo(
                referrer=meta.referrer,
                team="eap",
                feature="eap",
                tenant_ids={
                    "organization_id": meta.organization_id,
                    "referrer": "eap.route_outcomes",
                    # Internal system query for tier routing; exempt from outcomes
                    # storage per-tenant rate limits (see SNUBA-A3V).
                    "cross_org_query": 1,
                },
                app_id=AppID("eap"),
                parent_api="eap.route_outcomes",
            ),
        )
        treeify_or_and_conditions(query)
        res = run_query(
            dataset=PluggableDataset(name="eap", all_entities=[]),
            request=snuba_request,
            timer=routing_context.timer,
        )
        explanation["estimation_sql"] = res.extra.get("sql", "")
        return num_items_from_outcomes_result(res.result)

    def _get_quota_allowance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        routing_context: RoutingContext | None,
    ) -> QuotaAllowance:
        if routing_context is None:
            self.metrics.increment("missing_routing_context")
            sentry_sdk.capture_message(
                "OutcomesTierPolicy called without routing_context", level="error"
            )
            return self._no_opinion({"reason": "missing_routing_context"})

        # Function-local imports break circular imports with web.rpc.__init__.
        from snuba.web.rpc.storage_routing.common import extract_message_meta
        from snuba.web.rpc.storage_routing.routing_strategies.common import (
            ITEM_TYPE_FULL_RETENTION,
            ITEM_TYPE_TO_OUTCOME_CATEGORY,
        )

        meta = extract_message_meta(routing_context.in_msg)
        if _is_flex_time_mode(meta):
            return self._no_opinion()

        initial_tier = _get_initial_tier(meta)
        tier = initial_tier
        explanation: dict[str, Any] = {}

        standard_retention = get_retention_days_config()["standard"]
        requested_retention_days = meta.standard_retention_days
        if requested_retention_days > 0:
            standard_retention_days = min(requested_retention_days, standard_retention["max"])
        else:
            standard_retention_days = standard_retention["default"]
        standard_retention_cutoff = datetime.now(tz=UTC) - timedelta(
            days=standard_retention_days + 1
        )

        if (
            standard_retention_cutoff.timestamp() > meta.start_timestamp.seconds
            and meta.trace_item_type not in ITEM_TYPE_FULL_RETENTION
        ):
            tier = Tier.TIER_8

        is_highest_accuracy = _is_highest_accuracy_mode(meta)
        set_current_span_attributes(
            {
                "downsampling_mode": "highest_accuracy" if is_highest_accuracy else "normal",
            }
        )
        if is_highest_accuracy or meta.trace_item_type not in ITEM_TYPE_TO_OUTCOME_CATEGORY:
            tier = max(tier, initial_tier)
            explanation["tier"] = tier.name
            return self._tier_allowance(tier, explanation)

        start_ts = meta.start_timestamp.seconds
        end_ts = meta.end_timestamp.seconds
        time_range_secs = end_ts - start_ts
        min_timerange = self._resolve_min_timerange_to_query_outcomes()
        if time_range_secs < min_timerange:
            explanation["min_timerange_to_query_outcomes"] = min_timerange
            explanation["time_range_secs"] = time_range_secs
            tier = max(tier, initial_tier)
            explanation["tier"] = tier.name
            return self._tier_allowance(tier, explanation)

        ingested_items = self._get_ingested_items_for_timerange(routing_context, meta, explanation)
        explanation["ingested_items"] = ingested_items
        max_items = self._resolve_max_items_before_downsampling(meta.organization_id)
        explanation["max_items_before_downsampling"] = max_items

        tier = max(
            tier,
            _get_tier_from_downgrade_level(
                initial_tier,
                _select_downgrade_level(ingested_items, max_items),
            ),
            initial_tier,
        )
        explanation["tier"] = tier.name

        set_current_span_attributes(
            {
                "ingested_items": ingested_items,
                "max_items_before_downsampling": max_items,
                "tier": tier.name,
            }
        )
        return self._tier_allowance(tier, explanation)

    def _tier_allowance(self, tier: Tier, explanation: dict[str, Any]) -> QuotaAllowance:
        return QuotaAllowance(
            can_run=True,
            explanation=explanation,
            is_throttled=False,
            throttle_threshold=MAX_THRESHOLD,
            rejection_threshold=MAX_THRESHOLD,
            quota_used=0,
            quota_unit=NO_UNITS,
            suggestion=NO_SUGGESTION,
            tier=tier,
            time_window=None,
        )

    def _update_quota_balance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        result_or_error: QueryResultOrError,
    ) -> None:
        return None
