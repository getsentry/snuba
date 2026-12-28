from __future__ import annotations

import uuid
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import sentry_sdk
from google.protobuf.json_format import MessageToDict
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.endpoint_get_traces_pb2 import GetTracesRequest
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import TraceItemTableRequest
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType
from sentry_relay.consts import DataCategory

from snuba.attribution.appid import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.clickhouse.query import Expression
from snuba.configs.configuration import Configuration, ResourceIdentifier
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
    RoutingContext,
    extract_message_meta,
)
from snuba.query.allocation_policies.bytes_scanned_policy import Enforce
from snuba.query.data_source.simple import Entity
from snuba.query.dsl import Functions as f
from snuba.query.dsl import and_cond, column, in_cond, literal, literals_array
from snuba.query.logical import Query
from snuba.query.query_settings import OutcomesQuerySettings
from snuba.reader import Result
from snuba.request import Request as SnubaRequest
from snuba.state.retention import get_retention_days_config
from snuba.state.sentry_options import get_option
from snuba.utils.metrics.util import set_current_span_attributes

DEFAULT_LIMIT = 1_000_000_000
DEFAULT_SKIP_BELOW_SECONDS = 3600 * 4
_HOURLY_OUTCOMES_RETENTION_DAYS = 90
_ACCEPTED_OUTCOME = 0
_DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"
_TIER_BY_CONFIG_VALUE = {tier.value: tier for tier in Tier.valid_tiers()}

_ITEM_TYPE_TO_OUTCOME_CATEGORY = {
    TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED: DataCategory.DEFAULT,
    TraceItemType.TRACE_ITEM_TYPE_SPAN: DataCategory.SPAN_INDEXED,
    TraceItemType.TRACE_ITEM_TYPE_LOG: DataCategory.LOG_ITEM,
    TraceItemType.TRACE_ITEM_TYPE_METRIC: DataCategory.TRACE_METRIC,
}

_ITEM_TYPE_FULL_RETENTION = {
    TraceItemType.TRACE_ITEM_TYPE_UPTIME_RESULT,
    TraceItemType.TRACE_ITEM_TYPE_PREPROD,
    TraceItemType.TRACE_ITEM_TYPE_OCCURRENCE,
}


def _select_downgrade_level(ingested_items: int, limit: int, max_level: int = 4) -> int:
    level = 0
    while ingested_items > limit * 10**level:
        level += 1
        if level >= max_level:
            break
    return level


def _step_tier(initial_tier: Tier, levels: int) -> Tier:
    ladder = Tier.valid_tiers()
    idx = ladder.index(initial_tier)
    return ladder[min(idx + levels, len(ladder) - 1)]


def _timestamp_literal(ts_seconds: int) -> Expression:
    return f.toDateTime(datetime.fromtimestamp(ts_seconds, tz=UTC).strftime(_DATETIME_FORMAT))


def _num_items_from_result(result: Result) -> int:
    data = result.get("data") or []
    return int(data[0].get("num_items") or 0) if data else 0


def _get_initial_tier(meta: RequestMeta) -> Tier:
    tier = _TIER_BY_CONFIG_VALUE.get(get_option("default_tier", 1), Tier.TIER_1)
    if meta.downsampled_storage_config.mode == DownsampledStorageConfig.MODE_LOW_PRIORITY:
        low_priority_tier = _TIER_BY_CONFIG_VALUE.get(
            get_option("low_priority_tier", 8), Tier.TIER_8
        )
        tier = max(tier, low_priority_tier)
    return tier


def _retention_floor_tier(meta: RequestMeta) -> Tier:
    if meta.trace_item_type in _ITEM_TYPE_FULL_RETENTION:
        return Tier.TIER_1
    standard_retention = get_retention_days_config()["standard"]
    retention_days = (
        min(meta.standard_retention_days, standard_retention["max"])
        if meta.standard_retention_days > 0
        else standard_retention["default"]
    )
    cutoff = datetime.now(tz=UTC) - timedelta(days=retention_days + 1)
    return Tier.TIER_8 if cutoff.timestamp() > meta.start_timestamp.seconds else Tier.TIER_1


def _request_mode(meta: RequestMeta) -> DownsampledStorageConfig.Mode.ValueType | None:
    if not meta.HasField("downsampled_storage_config"):
        return None
    return meta.downsampled_storage_config.mode


def _use_daily_outcomes(meta: RequestMeta) -> bool:
    start = datetime.fromtimestamp(meta.start_timestamp.seconds, tz=UTC)
    end = datetime.fromtimestamp(meta.end_timestamp.seconds, tz=UTC)
    if end < start:
        return False
    cutoff = datetime.now(tz=UTC) - timedelta(days=_HOURLY_OUTCOMES_RETENTION_DAYS)
    return (end - start).days > _HOURLY_OUTCOMES_RETENTION_DAYS or start < cutoff


def _item_types_in_query(
    routing_context: RoutingContext, meta: RequestMeta
) -> set[TraceItemType.ValueType]:
    in_msg = routing_context.in_msg
    item_types: set[TraceItemType.ValueType] = set()

    if isinstance(in_msg, (TraceItemTableRequest, TimeSeriesRequest)):
        item_types |= {t.item_type for t in getattr(in_msg, "trace_filters", [])}
    elif isinstance(in_msg, GetTracesRequest):
        item_types |= {flt.item_type for flt in getattr(in_msg, "filters", [])}

    if not item_types and meta.trace_item_type != TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED:
        item_types.add(meta.trace_item_type)

    return item_types


class OutcomesTierPolicy(AllocationPolicy):
    """Selects an EAP sampling tier from ingested item counts in the outcomes table.

    Mimics OutcomesBasedRoutingStrategy for all non-flextime modes. Settings come
    only from the allocation_policies.EAP match block:

    - limit: max ingested items before downsampling.
    - skip_below_seconds: skip the outcomes query when the window is shorter than this.
    - enforce: always | never.
    """

    def __init__(
        self,
        storage_key: ResourceIdentifier,
        *,
        enforce: Enforce | str = Enforce.ALWAYS,
        limit: int = DEFAULT_LIMIT,
        skip_below_seconds: int = DEFAULT_SKIP_BELOW_SECONDS,
        thresholds: Mapping[str, Mapping[str, float]] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(storage_key, thresholds=thresholds, **kwargs)
        self._enforce = Enforce(enforce)
        self._limit = limit
        self._skip_below_seconds = skip_below_seconds

    def _additional_config_definitions(self) -> list[Configuration]:
        return []

    @property
    def is_enforced(self) -> bool:
        return self._enforce is not Enforce.NEVER

    @property
    def is_pardonable(self) -> bool:
        return self._enforce is Enforce.PARDON

    def _allowance(
        self, tier: Tier | None, explanation: dict[str, Any] | None = None
    ) -> QuotaAllowance:
        return QuotaAllowance(
            can_run=True,
            explanation=explanation or {},
            is_throttled=False,
            throttle_threshold=MAX_THRESHOLD,
            rejection_threshold=MAX_THRESHOLD,
            quota_used=0,
            quota_unit=NO_UNITS,
            suggestion=NO_SUGGESTION,
            tier=tier,
        )

    def _query_ingested_items(
        self, routing_context: RoutingContext, meta: RequestMeta
    ) -> tuple[int, str]:
        # Deferred because datasets.storage imports allocation_policies during startup.
        from snuba.datasets.entities.factory import get_entity
        from snuba.datasets.pluggable_dataset import PluggableDataset
        from snuba.web.query import run_query

        categories = [
            _ITEM_TYPE_TO_OUTCOME_CATEGORY.get(
                item_type,
                _ITEM_TYPE_TO_OUTCOME_CATEGORY[TraceItemType.TRACE_ITEM_TYPE_UNSPECIFIED],
            )
            for item_type in _item_types_in_query(routing_context, meta)
        ]
        entity = Entity(
            key=EntityKey("outcomes"),
            schema=get_entity(EntityKey("outcomes")).get_data_model(),
            sample=None,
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
                in_cond(
                    column("project_id"),
                    literals_array(
                        alias=None,
                        literals=[literal(pid) for pid in meta.project_ids],
                    ),
                ),
                f.equals(column("org_id"), meta.organization_id),
                f.less(column("timestamp"), _timestamp_literal(meta.end_timestamp.seconds)),
                f.greaterOrEquals(
                    column("timestamp"), _timestamp_literal(meta.start_timestamp.seconds)
                ),
                f.equals(column("outcome"), _ACCEPTED_OUTCOME),
                in_cond(column("category"), f.array(*categories)),
            ),
        )
        snuba_request = SnubaRequest(
            id=uuid.uuid4(),
            original_body=MessageToDict(routing_context.in_msg),
            query=query,
            query_settings=OutcomesQuerySettings(use_daily=_use_daily_outcomes(meta)),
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
        res = run_query(
            dataset=PluggableDataset(name="eap", all_entities=[]),
            request=snuba_request,
            timer=routing_context.timer,
        )
        return _num_items_from_result(res.result), res.extra.get("sql", "")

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
            return self._allowance(None, {"reason": "missing_routing_context"})

        meta = extract_message_meta(routing_context.in_msg)
        mode = _request_mode(meta)
        if mode == DownsampledStorageConfig.Mode.MODE_HIGHEST_ACCURACY_FLEXTIME:
            return self._allowance(None)

        initial_tier = _get_initial_tier(meta)
        tier = max(initial_tier, _retention_floor_tier(meta))

        is_highest_accuracy = mode == DownsampledStorageConfig.MODE_HIGHEST_ACCURACY
        set_current_span_attributes(
            {"downsampling_mode": "highest_accuracy" if is_highest_accuracy else "normal"}
        )
        if is_highest_accuracy or meta.trace_item_type not in _ITEM_TYPE_TO_OUTCOME_CATEGORY:
            return self._allowance(tier, {"tier": tier.name})

        time_range_secs = meta.end_timestamp.seconds - meta.start_timestamp.seconds
        if time_range_secs < self._skip_below_seconds:
            return self._allowance(
                tier,
                {
                    "skip_below_seconds": self._skip_below_seconds,
                    "time_range_secs": time_range_secs,
                    "tier": tier.name,
                },
            )

        ingested_items, estimation_sql = self._query_ingested_items(routing_context, meta)
        downgrade_levels = _select_downgrade_level(ingested_items, self._limit)
        tier = max(tier, _step_tier(initial_tier, downgrade_levels))

        set_current_span_attributes(
            {
                "ingested_items": ingested_items,
                "max_items_before_downsampling": self._limit,
                "tier": tier.name,
            }
        )
        return self._allowance(
            tier,
            {
                "estimation_sql": estimation_sql,
                "ingested_items": ingested_items,
                "limit": self._limit,
                "tier": tier.name,
            },
        )

    def _update_quota_balance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        result_or_error: QueryResultOrError,
    ) -> None:
        return None
