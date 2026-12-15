from __future__ import annotations

import math
import uuid
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

import sentry_sdk
from google.protobuf.json_format import MessageToDict
from google.protobuf.timestamp_pb2 import Timestamp as TimestampProto
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta

from snuba.attribution.appid import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.clickhouse.query import Expression
from snuba.configs.configuration import (
    CONFIGURABLE_COMPONENT_OVERRIDES_KEY,
    Configuration,
    ResourceIdentifier,
)
from snuba.datasets.entities.entity_key import EntityKey
from snuba.downsampled_storage_tiers import TimeWindow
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
from snuba.query.query_settings import HTTPQuerySettings
from snuba.request import Request as SnubaRequest
from snuba.state.sentry_options import get_mapped_option

if TYPE_CHECKING:
    from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import RoutingContext

DEFAULT_MAX_ITEMS_TO_QUERY = 100_000_000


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


class OutcomesFlexTimePolicy(AllocationPolicy):
    """Adjusts the query time window for MODE_HIGHEST_ACCURACY_FLEXTIME requests.

    Mimics OutcomesFlexTimeRoutingStrategy. Self-gates on
    MODE_HIGHEST_ACCURACY_FLEXTIME and returns no opinion for all other modes.
    """

    def __init__(
        self,
        storage_key: ResourceIdentifier,
        *,
        enforce: Enforce | str = Enforce.ALWAYS,
        max_items_to_query: int | None = None,
        thresholds: Mapping[str, Mapping[str, float]] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(storage_key, thresholds=thresholds, **kwargs)
        self._enforce = Enforce(enforce)
        self._max_items_to_query = max_items_to_query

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

    def _resolve_max_items_to_query(self) -> int:
        if self._max_items_to_query is not None:
            return self._max_items_to_query

        # Temporary dual-read fallback during rollout; deleted once strategies are removed.
        legacy_val = get_mapped_option(
            CONFIGURABLE_COMPONENT_OVERRIDES_KEY,
            "eap_items.OutcomesFlexTimeRoutingStrategy.max_items_to_query",
            0,
        )
        if isinstance(legacy_val, (int, float)) and int(legacy_val) > 0:
            return int(legacy_val)
        return DEFAULT_MAX_ITEMS_TO_QUERY

    def _get_request_time_window(
        self, routing_context: RoutingContext, meta: RequestMeta
    ) -> TimeWindow:
        from snuba.web.rpc.common.pagination import FlexibleTimeWindowPageWithFilters

        if routing_context.in_msg.HasField("page_token"):
            time_window = FlexibleTimeWindowPageWithFilters(
                getattr(routing_context.in_msg, "page_token")  # noqa: B009  # proto dynamic attr
            ).get_time_window()
            if time_window:
                return time_window
        return TimeWindow(
            start_timestamp=meta.start_timestamp,
            end_timestamp=meta.end_timestamp,
        )

    def _get_ingested_items_for_timerange(
        self,
        routing_context: RoutingContext,
        meta: RequestMeta,
        time_window: TimeWindow,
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
                    time_window.start_timestamp.seconds,
                    time_window.end_timestamp.seconds,
                ),
                f.equals(column("outcome"), Outcome.ACCEPTED),
                f.equals(column("category"), ITEM_TYPE_TO_OUTCOME_CATEGORY[meta.trace_item_type]),
            ),
        )
        snuba_request = SnubaRequest(
            id=uuid.uuid4(),
            original_body=MessageToDict(routing_context.in_msg),
            query=query,
            query_settings=HTTPQuerySettings(),
            attribution_info=AttributionInfo(
                referrer=meta.referrer,
                team="eap",
                feature="eap",
                tenant_ids={
                    "organization_id": meta.organization_id,
                    "referrer": "eap.route_outcomes",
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
                "OutcomesFlexTimePolicy called without routing_context", level="error"
            )
            return self._no_opinion({"reason": "missing_routing_context"})

        from snuba.web.rpc.storage_routing.common import extract_message_meta
        from snuba.web.rpc.storage_routing.routing_strategies.common import (
            ITEM_TYPE_TO_OUTCOME_CATEGORY,
        )

        meta = extract_message_meta(routing_context.in_msg)
        if not (
            meta.HasField("downsampled_storage_config")
            and meta.downsampled_storage_config.mode
            == DownsampledStorageConfig.Mode.MODE_HIGHEST_ACCURACY_FLEXTIME
        ):
            return self._no_opinion()

        explanation: dict[str, Any] = {}
        if meta.trace_item_type not in ITEM_TYPE_TO_OUTCOME_CATEGORY:
            explanation["unknown_item_type"] = True
            sentry_sdk.capture_message(
                f"Trace Item {meta.trace_item_type} does not have an associated outcome"
            )
            return self._no_opinion(explanation)

        original_time_window = self._get_request_time_window(routing_context, meta)
        original_end_ts = original_time_window.end_timestamp.seconds
        original_start_ts = original_time_window.start_timestamp.seconds
        max_items = self._resolve_max_items_to_query()
        explanation["max_items_to_query"] = max_items

        ingested_items = self._get_ingested_items_for_timerange(
            routing_context, meta, original_time_window, explanation
        )
        explanation["ingested_items"] = ingested_items

        factor = ingested_items / max_items
        if factor > 1:
            window_length = original_end_ts - original_start_ts
            adjusted_window = TimeWindow(
                start_timestamp=TimestampProto(
                    seconds=original_end_ts - math.floor(window_length / factor)
                ),
                end_timestamp=TimestampProto(seconds=original_end_ts),
            )
        else:
            adjusted_window = original_time_window

        explanation["time_window_adjusted"] = True
        explanation["time_window"] = repr(adjusted_window)

        return QuotaAllowance(
            can_run=True,
            explanation=explanation,
            is_throttled=False,
            throttle_threshold=MAX_THRESHOLD,
            rejection_threshold=MAX_THRESHOLD,
            quota_used=0,
            quota_unit=NO_UNITS,
            suggestion=NO_SUGGESTION,
            tier=None,
            time_window=adjusted_window,
        )

    def _update_quota_balance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        result_or_error: QueryResultOrError,
    ) -> None:
        return None
