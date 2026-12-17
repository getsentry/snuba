from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest import mock

import pytest
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_options.testing import override_options
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import TimeSeriesRequest
from sentry_protos.snuba.v1.endpoint_trace_item_table_pb2 import TraceItemTableRequest
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType

from snuba.configs.configuration import (
    CONFIGURABLE_COMPONENT_OVERRIDES_KEY,
    Configuration,
    ResourceIdentifier,
)
from snuba.downsampled_storage_tiers import Tier, TimeWindow
from snuba.query.allocation_policies import (
    MAX_THRESHOLD,
    NO_SUGGESTION,
    NO_UNITS,
    AllocationPolicy,
    QueryResultOrError,
    QuotaAllowance,
)
from snuba.query.allocation_policies.outcomes_flex_time_policy import OutcomesFlexTimePolicy
from snuba.query.allocation_policies.outcomes_tier_policy import OutcomesTierPolicy
from snuba.utils.metrics.timer import Timer
from snuba.web import QueryResult
from snuba.web.rpc.storage_routing.routing_strategies.outcomes_based import (
    OutcomesBasedRoutingStrategy,
)
from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import (
    BaseRoutingStrategy,
    RoutingContext,
)

EAP = ResourceIdentifier("EAP")
TENANT_IDS: dict[str, str | int] = {"organization_id": 42, "referrer": "test"}


def _make_context(
    *,
    mode: DownsampledStorageConfig.Mode.ValueType = DownsampledStorageConfig.MODE_NORMAL,
    hours: int = 24,
    start_days_ago: int | None = None,
    item_type: TraceItemType.ValueType = TraceItemType.TRACE_ITEM_TYPE_SPAN,
    organization_id: int = 42,
    standard_retention_days: int = 0,
    table_request: bool = False,
) -> RoutingContext:
    now = datetime.now(tz=UTC)
    if start_days_ago is not None:
        start = now - timedelta(days=start_days_ago)
        end = start + timedelta(hours=hours)
    else:
        end = now
        start = end - timedelta(hours=hours)

    meta = RequestMeta(
        organization_id=organization_id,
        project_ids=[1, 2],
        referrer="test",
        start_timestamp=Timestamp(seconds=int(start.timestamp())),
        end_timestamp=Timestamp(seconds=int(end.timestamp())),
        trace_item_type=item_type,
        downsampled_storage_config=DownsampledStorageConfig(mode=mode),
        standard_retention_days=standard_retention_days,
    )
    msg = TraceItemTableRequest(meta=meta) if table_request else TimeSeriesRequest(meta=meta)
    return RoutingContext(timer=Timer("test"), in_msg=msg, query_id=str(uuid.uuid4()))


def _fake_outcomes_result(num_items: int) -> QueryResult:
    return QueryResult(
        result={"data": [{"num_items": num_items}]},
        extra={
            "sql": "SELECT sum(quantity) AS num_items FROM outcomes",
            "stats": {},
            "experiments": {},
        },
    )


def test_outcomes_tier_policy_none_context_logs_and_returns_no_opinion() -> None:
    policy = OutcomesTierPolicy(EAP)
    with mock.patch("sentry_sdk.capture_message") as capture:
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=None)

    assert allowance.can_run is True
    assert allowance.tier is None
    assert allowance.time_window is None
    assert allowance.explanation["reason"] == "missing_routing_context"
    capture.assert_called_once()


def test_outcomes_tier_policy_ignores_flextime_mode() -> None:
    policy = OutcomesTierPolicy(EAP)
    ctx = _make_context(mode=DownsampledStorageConfig.MODE_HIGHEST_ACCURACY_FLEXTIME)
    allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)
    assert allowance.tier is None


def test_outcomes_tier_policy_highest_accuracy_skips_outcomes_query() -> None:
    policy = OutcomesTierPolicy(EAP)
    ctx = _make_context(mode=DownsampledStorageConfig.MODE_HIGHEST_ACCURACY, hours=48)
    with mock.patch("snuba.web.query.run_query") as run_q:
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    assert allowance.tier == Tier.TIER_1
    run_q.assert_not_called()


def test_outcomes_tier_policy_short_timerange_skips_outcomes_query() -> None:
    policy = OutcomesTierPolicy(EAP, min_timerange_to_query_outcomes=3600 * 4)
    ctx = _make_context(hours=1)
    with mock.patch("snuba.web.query.run_query") as run_q:
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    assert allowance.tier == Tier.TIER_1
    assert allowance.explanation["min_timerange_to_query_outcomes"] == 3600 * 4
    run_q.assert_not_called()


@pytest.mark.parametrize(
    ("ingested_items", "expected_tier"),
    [
        (500, Tier.TIER_1),
        (1_500, Tier.TIER_8),
        (15_000, Tier.TIER_64),
        (150_000, Tier.TIER_512),
    ],
)
def test_outcomes_tier_policy_downgrades_by_ingested_items(
    ingested_items: int, expected_tier: Tier
) -> None:
    policy = OutcomesTierPolicy(EAP, max_items_before_downsampling=1_000)
    ctx = _make_context(hours=24)
    with mock.patch(
        "snuba.web.query.run_query", return_value=_fake_outcomes_result(ingested_items)
    ):
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    assert allowance.tier == expected_tier
    assert allowance.explanation["ingested_items"] == ingested_items
    assert allowance.explanation["max_items_before_downsampling"] == 1_000
    assert allowance.explanation["tier"] == expected_tier.name
    # Policy must not mutate routing_context.extra_info.
    assert ctx.extra_info == {}


def test_outcomes_tier_policy_low_priority_steps_from_initial_tier() -> None:
    policy = OutcomesTierPolicy(EAP, max_items_before_downsampling=1_000)
    ctx = _make_context(mode=DownsampledStorageConfig.MODE_LOW_PRIORITY, hours=24)
    with mock.patch("snuba.web.query.run_query", return_value=_fake_outcomes_result(1_500)):
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    # initial_tier is TIER_8, level=1 steps TIER_8 -> TIER_64 (matching OutcomesBasedRoutingStrategy).
    assert allowance.tier == Tier.TIER_64


def test_outcomes_tier_policy_retention_cutoff_forces_tier_8() -> None:
    policy = OutcomesTierPolicy(EAP)
    ctx = _make_context(
        mode=DownsampledStorageConfig.MODE_HIGHEST_ACCURACY,
        start_days_ago=60,
        hours=24,
        standard_retention_days=30,
    )
    allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)
    assert allowance.tier == Tier.TIER_8


def test_outcomes_tier_policy_dual_read_precedence() -> None:
    legacy_key = (
        "eap_items.OutcomesBasedRoutingStrategy.max_items_before_downsampling|organization_id:42"
    )
    ctx = _make_context(hours=24)
    with (
        override_options("snuba", {CONFIGURABLE_COMPONENT_OVERRIDES_KEY: {legacy_key: 5_000}}),
        mock.patch("snuba.web.query.run_query", return_value=_fake_outcomes_result(2_000)),
    ):
        # No kwarg -> falls back to legacy per-org key (5_000 -> TIER_1).
        fallback_allowance = OutcomesTierPolicy(EAP).get_quota_allowance(
            TENANT_IDS, "q1", routing_context=ctx
        )
        assert fallback_allowance.tier == Tier.TIER_1
        assert fallback_allowance.explanation["max_items_before_downsampling"] == 5_000

        # Explicit kwarg wins over legacy key (1_000 -> TIER_8).
        explicit_allowance = OutcomesTierPolicy(
            EAP, max_items_before_downsampling=1_000
        ).get_quota_allowance(TENANT_IDS, "q2", routing_context=ctx)
        assert explicit_allowance.tier == Tier.TIER_8
        assert explicit_allowance.explanation["max_items_before_downsampling"] == 1_000


def test_outcomes_tier_policy_enforce_never_clears_tier_keeps_explanation() -> None:
    policy = OutcomesTierPolicy(EAP, enforce="never", max_items_before_downsampling=1_000)
    ctx = _make_context(hours=24)
    with mock.patch("snuba.web.query.run_query", return_value=_fake_outcomes_result(15_000)):
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    assert allowance.can_run is True
    assert allowance.tier is None
    assert allowance.explanation["tier"] == "TIER_64"
    assert allowance.explanation["ingested_items"] == 15_000


def test_outcomes_flex_time_policy_none_context_and_non_flextime() -> None:
    policy = OutcomesFlexTimePolicy(EAP)
    with mock.patch("sentry_sdk.capture_message") as capture:
        none_allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=None)
    assert none_allowance.time_window is None
    capture.assert_called_once()

    normal_ctx = _make_context(mode=DownsampledStorageConfig.MODE_NORMAL, table_request=True)
    normal_allowance = policy.get_quota_allowance(TENANT_IDS, "q2", routing_context=normal_ctx)
    assert normal_allowance.time_window is None


def test_outcomes_flex_time_policy_narrows_window_and_serializes() -> None:
    policy = OutcomesFlexTimePolicy(EAP, max_items_to_query=1_000)
    ctx = _make_context(
        mode=DownsampledStorageConfig.MODE_HIGHEST_ACCURACY_FLEXTIME,
        hours=24,
        table_request=True,
    )
    assert isinstance(ctx.in_msg, TraceItemTableRequest)
    end_s = ctx.in_msg.meta.end_timestamp.seconds
    start_s = ctx.in_msg.meta.start_timestamp.seconds
    with mock.patch("snuba.web.query.run_query", return_value=_fake_outcomes_result(2_000)):
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    assert allowance.time_window is not None
    assert allowance.time_window.end_timestamp.seconds == end_s
    assert allowance.time_window.start_timestamp.seconds == end_s - (end_s - start_s) // 2
    # to_dict() must be cleanly JSON-serializable.
    serialized = json.dumps(allowance.to_dict())
    decoded = json.loads(serialized)
    assert decoded["time_window"]["end_timestamp"] == end_s


def test_outcomes_flex_time_policy_enforce_never_clears_window() -> None:
    policy = OutcomesFlexTimePolicy(EAP, enforce="never", max_items_to_query=1_000)
    ctx = _make_context(
        mode=DownsampledStorageConfig.MODE_HIGHEST_ACCURACY_FLEXTIME,
        hours=24,
        table_request=True,
    )
    with mock.patch("snuba.web.query.run_query", return_value=_fake_outcomes_result(2_000)):
        allowance = policy.get_quota_allowance(TENANT_IDS, "q1", routing_context=ctx)

    assert allowance.time_window is None
    assert "time_window" in allowance.explanation


def test_combine_tier_and_time_window_and_shadow_vs_cutover() -> None:
    class FixedOpinionPolicy(AllocationPolicy):
        def __init__(
            self,
            storage_key: ResourceIdentifier,
            *,
            tier: Tier | None = None,
            time_window: TimeWindow | None = None,
            enforced: bool = True,
        ) -> None:
            super().__init__(storage_key)
            self._tier = tier
            self._time_window = time_window
            self._enforced = enforced

        def _additional_config_definitions(self) -> list[Configuration]:
            return []

        @property
        def is_enforced(self) -> bool:
            return self._enforced

        def _get_quota_allowance(
            self,
            tenant_ids: dict[str, str | int],
            query_id: str,
            routing_context: Any,
        ) -> QuotaAllowance:
            return QuotaAllowance(
                can_run=True,
                explanation={"tier": self._tier.name} if self._tier else {},
                is_throttled=False,
                throttle_threshold=MAX_THRESHOLD,
                rejection_threshold=MAX_THRESHOLD,
                quota_used=0,
                quota_unit=NO_UNITS,
                suggestion=NO_SUGGESTION,
                tier=self._tier,
                time_window=self._time_window,
            )

        def _update_quota_balance(
            self,
            tenant_ids: dict[str, str | int],
            query_id: str,
            result_or_error: QueryResultOrError,
        ) -> None:
            return None

    class PolicyA(FixedOpinionPolicy):
        pass

    class PolicyB(FixedOpinionPolicy):
        pass

    ctx = _make_context(hours=1)  # short timeframe -> strategy picks TIER_1
    strategy = OutcomesBasedRoutingStrategy()

    # Shadow (enforced=False): policy opinion cleared, strategy's TIER_1 stands.
    with mock.patch.object(
        BaseRoutingStrategy,
        "get_allocation_policies",
        return_value=[PolicyA(EAP, tier=Tier.TIER_64, enforced=False)],
    ):
        shadow_decision = strategy.get_routing_decision(ctx)
    assert shadow_decision.tier == Tier.TIER_1

    # Enforced combine: coarsest tier (TIER_64 > TIER_8) and narrowest window ([150, 250]).
    w1 = TimeWindow(Timestamp(seconds=100), Timestamp(seconds=250))
    w2 = TimeWindow(Timestamp(seconds=150), Timestamp(seconds=300))
    with mock.patch.object(
        BaseRoutingStrategy,
        "get_allocation_policies",
        return_value=[
            PolicyA(EAP, tier=Tier.TIER_8, time_window=w1, enforced=True),
            PolicyB(EAP, tier=Tier.TIER_64, time_window=w2, enforced=True),
        ],
    ):
        cutover_decision = strategy.get_routing_decision(ctx)
    assert cutover_decision.tier == Tier.TIER_64
    assert cutover_decision.time_window == TimeWindow(
        Timestamp(seconds=150), Timestamp(seconds=250)
    )
