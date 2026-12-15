"""Checks the allocation policy config proposed in getsentry/sentry-options-automator#11121.

Each test loads one target's effective options from the fixture and checks the
policies, max_threads, downsampling, and rejections that Snuba derives from
them. Cluster load is mocked at `_get_cluster_loadinfo`, so the
`storage_routing.enable_get_cluster_loadinfo` gate still applies.
"""

import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest import mock

import pytest
import yaml
from google.protobuf.timestamp_pb2 import Timestamp
from sentry_options.testing import override_options
from sentry_protos.snuba.v1.downsampled_storage_pb2 import DownsampledStorageConfig
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import TimeSeriesRequest
from sentry_protos.snuba.v1.request_common_pb2 import RequestMeta, TraceItemType

from snuba.clusters.load_info import LoadInfo
from snuba.configs.configuration import Configuration, ResourceIdentifier
from snuba.downsampled_storage_tiers import Tier
from snuba.query.allocation_policies import (
    AllocationPolicy,
    AllocationPolicyViolations,
    PassthroughPolicy,
    QueryResultOrError,
)
from snuba.query.allocation_policies.resolver import (
    get_active_allocation_policies,
    get_max_threads,
)
from snuba.query.query_settings import HTTPQuerySettings
from snuba.utils.metrics.timer import Timer
from snuba.web import QueryResult
from snuba.web.db_query import _apply_allocation_policies_quota
from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import (
    BaseRoutingStrategy,
    RoutingContext,
    RoutingDecision,
)

_FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "options_automator_11121.yaml")
with open(_FIXTURE) as f:
    TARGETS: dict[str, dict[str, Any]] = yaml.safe_load(f)

ORG = 1
# Synthetic id standing in for the org-scoped override in the de config.
DE_GUARDED_ORG = 1001
REFERRER = "api.explore.timeseries"
AUTH_TOKEN_REFERRER = "api.auth-token.events"
SUBSCRIPTION_REFERRER = "subscriptions_executor"
TB = 10**12

NEVER = "never"
ALWAYS = "always"
PARDON = "pardon"
PASSTHROUGH = {"PassthroughPolicy": "passthrough"}
EAP_NEVER = {
    "BytesScannedPerOrgRefPolicy": NEVER,
    "ConcurrentQueriesPerOrgPolicy": NEVER,
    "ConcurrentQueriesPerRefPolicy": NEVER,
}

# Storages whose entries the PR removes. They resolve to a passthrough policy
# and Snuba's default max_threads.
REMOVED_US_STORAGES = [
    "errors",
    "errors_ro",
    "replays",
    "replays_aggregated",
    "discover",
    "functions_raw",
    "group_attributes",
    "groupedmessages",
    "metrics_counters",
    "metrics_distributions",
    "metrics_raw",
    "metrics_sets",
    "org_metrics_counters",
    "profiles",
    "search_issues",
    "transactions",
]
OUTCOMES_STORAGES = [
    "outcomes_cross_org_hourly",
    "outcomes_daily",
    "outcomes_hourly",
    "outcomes_raw",
]


@contextmanager
def _target(name: str, load: LoadInfo | None = None) -> Iterator[None]:
    with (
        override_options("snuba", TARGETS[name]),
        mock.patch("snuba.clusters.load_info._get_cluster_loadinfo", return_value=load),
    ):
        yield


def _load(cluster_load: float) -> LoadInfo:
    return LoadInfo(cluster_load=cluster_load, concurrent_queries=1.0)


def _tenant(referrer: str = REFERRER, org: int = ORG) -> dict[str, str | int]:
    return {"organization_id": org, "referrer": referrer}


def _mode(policy: AllocationPolicy) -> str:
    if isinstance(policy, PassthroughPolicy):
        return "passthrough"
    if not policy.is_enforced:
        return NEVER
    return PARDON if policy.is_pardonable else ALWAYS


def _resolve(
    target: str, resource: str, tenant_ids: dict[str, str | int]
) -> tuple[dict[str, str], int]:
    with _target(target):
        policies = get_active_allocation_policies(ResourceIdentifier(resource), tenant_ids)
        max_threads = get_max_threads(ResourceIdentifier(resource), tenant_ids)
    return {p.class_name(): _mode(p) for p in policies}, max_threads


def _scan(policy: AllocationPolicy, tenant_ids: dict[str, str | int], progress_bytes: int) -> None:
    policy.update_quota_balance(
        tenant_ids,
        uuid.uuid4().hex,
        QueryResultOrError(
            query_result=QueryResult(
                result={"profile": {"progress_bytes": progress_bytes}},
                extra={"stats": {}, "sql": "", "experiments": {}},
            ),
            error=None,
        ),
    )


def _scan_eap(target: str, tenant_ids: dict[str, str | int], progress_bytes: int) -> None:
    with _target(target):
        policies = get_active_allocation_policies(ResourceIdentifier("EAP"), tenant_ids)
    (bytes_policy,) = [p for p in policies if p.class_name() == "BytesScannedPerOrgRefPolicy"]
    _scan(bytes_policy, tenant_ids, progress_bytes)


class _FixedTierStrategy(BaseRoutingStrategy):
    """Routes like OutcomesBasedRoutingStrategy minus its outcomes query, so the
    tier only moves when load crosses a downsample threshold."""

    def _additional_config_definitions(self) -> list[Configuration]:
        return []

    def _update_routing_decision(self, routing_decision: RoutingDecision) -> None:
        pass


def _route(
    target: str,
    load: LoadInfo | None,
    referrer: str = REFERRER,
    org: int = ORG,
) -> RoutingDecision:
    end = Timestamp()
    end.GetCurrentTime()
    in_msg = TimeSeriesRequest(
        meta=RequestMeta(
            request_id=str(uuid.uuid4()),
            project_ids=[1, 2],
            organization_id=org,
            cogs_category="test",
            referrer=referrer,
            start_timestamp=Timestamp(seconds=end.seconds - 3600),
            end_timestamp=end,
            trace_item_type=TraceItemType.TRACE_ITEM_TYPE_SPAN,
            downsampled_storage_config=DownsampledStorageConfig(
                mode=DownsampledStorageConfig.MODE_NORMAL
            ),
        ),
        granularity_secs=60,
    )
    with _target(target, load):
        return _FixedTierStrategy().get_routing_decision(
            RoutingContext(in_msg=in_msg, timer=Timer("test"), query_id=uuid.uuid4().hex)
        )


@pytest.mark.parametrize(
    "target, resource, tenant_ids, expected_policies, expected_max_threads",
    [
        pytest.param("us", "EAP", _tenant(), EAP_NEVER, 16, id="us EAP"),
        pytest.param(
            "us",
            "EAP",
            _tenant(AUTH_TOKEN_REFERRER),
            {**EAP_NEVER, "BytesScannedPerOrgRefPolicy": ALWAYS},
            16,
            id="us EAP auth-token referrer",
        ),
        pytest.param(
            "us", "EAP", _tenant(SUBSCRIPTION_REFERRER), PASSTHROUGH, 16, id="us EAP subscriptions"
        ),
        pytest.param("us", "functions", _tenant(), PASSTHROUGH, 1, id="us functions"),
        pytest.param(
            "us",
            "functions",
            _tenant(SUBSCRIPTION_REFERRER),
            PASSTHROUGH,
            1,
            id="us functions subs",
        ),
        *(
            pytest.param("us", storage, _tenant(), PASSTHROUGH, 16, id=f"us {storage}")
            for storage in OUTCOMES_STORAGES
        ),
        *(
            pytest.param("us", storage, _tenant(), PASSTHROUGH, 10, id=f"us {storage}")
            for storage in REMOVED_US_STORAGES
        ),
        pytest.param("de", "EAP", _tenant(), EAP_NEVER, 16, id="de EAP"),
        pytest.param(
            "de",
            "EAP",
            _tenant(org=DE_GUARDED_ORG),
            {**EAP_NEVER, "BytesScannedPerOrgRefPolicy": PARDON},
            16,
            id="de EAP guarded org",
        ),
        pytest.param(
            "de", "EAP", _tenant(SUBSCRIPTION_REFERRER), PASSTHROUGH, 16, id="de EAP subscriptions"
        ),
        *(
            pytest.param("de", storage, _tenant(), PASSTHROUGH, 10, id=f"de {storage}")
            for storage in ["errors", "errors_ro", "discover", "search_issues", "outcomes_raw"]
        ),
        pytest.param(
            "s4s2", "EAP", _tenant(), {"ConcurrentQueriesPerOrgPolicy": NEVER}, 64, id="s4s2 EAP"
        ),
        *(
            pytest.param("s4s2", storage, _tenant(), PASSTHROUGH, 10, id=f"s4s2 {storage}")
            for storage in ["eap_items", "errors", "outcomes_raw"]
        ),
        *(
            pytest.param(target, storage, _tenant(), PASSTHROUGH, 10, id=f"{target} {storage}")
            for target in ["single_tenant"]
            for storage in ["EAP", "errors", "errors_ro", "outcomes_raw"]
        ),
    ],
)
def test_resolved_policies_and_max_threads(
    target: str,
    resource: str,
    tenant_ids: dict[str, str | int],
    expected_policies: dict[str, str],
    expected_max_threads: int,
) -> None:
    policies, max_threads = _resolve(target, resource, tenant_ids)
    assert policies == expected_policies
    assert max_threads == expected_max_threads


@pytest.mark.redis_db
@pytest.mark.parametrize(
    "target, load, referrer, expected_tier, expected_max_threads",
    [
        pytest.param("us", _load(50), REFERRER, Tier.TIER_1, 16, id="us under downsample"),
        pytest.param("us", _load(150), REFERRER, Tier.TIER_8, 16, id="us over downsample"),
        pytest.param("us", _load(500), REFERRER, Tier.TIER_8, 16, id="us over reject"),
        pytest.param("us", None, REFERRER, Tier.TIER_1, 16, id="us no load info"),
        pytest.param(
            "us", _load(500), SUBSCRIPTION_REFERRER, Tier.TIER_1, 16, id="us subscriptions hot"
        ),
        pytest.param(
            "us", _load(500), AUTH_TOKEN_REFERRER, Tier.TIER_8, 16, id="us auth-token hot"
        ),
        pytest.param("de", _load(40), REFERRER, Tier.TIER_1, 16, id="de under downsample"),
        pytest.param("de", _load(60), REFERRER, Tier.TIER_8, 16, id="de over downsample"),
        pytest.param(
            "de", _load(60), SUBSCRIPTION_REFERRER, Tier.TIER_1, 16, id="de subscriptions hot"
        ),
        pytest.param("s4s2", _load(500), REFERRER, Tier.TIER_1, 64, id="s4s2 hot"),
        pytest.param(
            "single_tenant", _load(500), REFERRER, Tier.TIER_1, 10, id="single_tenant hot"
        ),
    ],
)
def test_eap_routing_under_load(
    target: str,
    load: LoadInfo | None,
    referrer: str,
    expected_tier: Tier,
    expected_max_threads: int,
) -> None:
    decision = _route(target, load, referrer)
    assert decision.can_run is True
    assert decision.tier == expected_tier
    assert decision.is_downsampled is (expected_tier != Tier.TIER_1)
    assert decision.clickhouse_settings["max_threads"] == expected_max_threads
    assert "max_bytes_to_read" not in decision.clickhouse_settings


@pytest.mark.redis_db
def test_us_auth_token_referrer_rejects_over_20tb_even_when_idle() -> None:
    _scan_eap("us", _tenant(AUTH_TOKEN_REFERRER), 21 * TB)

    rejected = _route("us", _load(1), AUTH_TOKEN_REFERRER)
    assert rejected.can_run is False
    assert rejected.clickhouse_settings["max_threads"] == 0

    # The counter is per org + referrer, and the policy is never-enforced for
    # other referrers.
    other_referrer = _route("us", _load(1), REFERRER)
    assert other_referrer.can_run is True
    assert other_referrer.clickhouse_settings["max_threads"] == 16


@pytest.mark.redis_db
def test_us_auth_token_referrer_under_20tb_runs() -> None:
    _scan_eap("us", _tenant(AUTH_TOKEN_REFERRER), 19 * TB)
    decision = _route("us", _load(1), AUTH_TOKEN_REFERRER)
    assert decision.can_run is True
    assert decision.clickhouse_settings["max_threads"] == 16


@pytest.mark.parametrize(
    "target, storage, expected_max_threads",
    [
        pytest.param("us", "functions", 1, id="us functions"),
        *(pytest.param("us", storage, 16, id=f"us {storage}") for storage in OUTCOMES_STORAGES),
        *(
            pytest.param("us", storage, 10, id=f"us {storage}")
            for storage in ["errors", "errors_ro", "replays", "transactions", "metrics_counters"]
        ),
        pytest.param("de", "errors", 10, id="de errors"),
        pytest.param("s4s2", "outcomes_raw", 10, id="s4s2 outcomes_raw"),
        pytest.param("single_tenant", "errors", 10, id="single_tenant errors"),
    ],
)
def test_snql_path_sets_max_threads_and_never_rejects(
    target: str, storage: str, expected_max_threads: int
) -> None:
    attribution_info = mock.Mock()
    attribution_info.tenant_ids = _tenant()
    query_settings = HTTPQuerySettings()
    stats: dict[str, Any] = {}
    with _target(target, LoadInfo(cluster_load=1000.0, concurrent_queries=1000.0)):
        policies = get_active_allocation_policies(
            ResourceIdentifier(storage), attribution_info.tenant_ids
        )
        try:
            _apply_allocation_policies_quota(
                query_settings=query_settings,
                attribution_info=attribution_info,
                formatted_query=mock.Mock(),
                stats=stats,
                allocation_policies=policies,
                query_id=uuid.uuid4().hex,
            )
        except AllocationPolicyViolations:
            pytest.fail(f"{target} {storage} rejected a query")

    assert stats["quota_allowance"]["summary"]["is_rejected"] is False
    quota = query_settings.get_resource_quota()
    assert quota is not None
    assert quota.max_threads == expected_max_threads
