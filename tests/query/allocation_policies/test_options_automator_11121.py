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
from dataclasses import dataclass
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
REFERRER = "api.explore.timeseries"
AUTH_TOKEN_REFERRER = "api.auth-token.events"
SUBSCRIPTION_REFERRER = "subscriptions_executor"
TB = 10**12
DEFAULT_MAX_THREADS = 10

NEVER = "never"
ALWAYS = "always"
PARDON = "pardon"
PASSTHROUGH = {"PassthroughPolicy": "passthrough"}
EAP_NEVER = {
    "BytesScannedPerOrgRefPolicy": NEVER,
    "ConcurrentQueriesPerOrgPolicy": NEVER,
    "ConcurrentQueriesPerOrgRefPolicy": NEVER,
}

# Storages whose entries the PR removes from us.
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


def _scan_eap(target: str, tenant_ids: dict[str, str | int], progress_bytes: int) -> None:
    with _target(target):
        policies = get_active_allocation_policies(ResourceIdentifier("EAP"), tenant_ids)
    (bytes_policy,) = [p for p in policies if p.class_name() == "BytesScannedPerOrgRefPolicy"]
    bytes_policy.update_quota_balance(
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


def _apply_snql_quota(target: str, storage: str) -> tuple[dict[str, Any], HTTPQuerySettings]:
    """Runs a query's policies for `storage` through the SnQL path under heavy load."""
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
    return stats, query_settings


# Resolution: which policies and max_threads each target builds.


@dataclass(frozen=True, kw_only=True)
class ResolveCase:
    target: str
    resource: str
    referrer: str = REFERRER
    expected_policies: dict[str, str]
    expected_max_threads: int


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            ResolveCase(
                target="us",
                resource="EAP",
                expected_policies=EAP_NEVER,
                expected_max_threads=16,
            ),
            id="default referrer",
        ),
        pytest.param(
            ResolveCase(
                target="us",
                resource="EAP",
                referrer=AUTH_TOKEN_REFERRER,
                expected_policies={**EAP_NEVER, "BytesScannedPerOrgRefPolicy": ALWAYS},
                expected_max_threads=16,
            ),
            id="auth-token referrer",
        ),
        pytest.param(
            ResolveCase(
                target="us",
                resource="EAP",
                referrer=SUBSCRIPTION_REFERRER,
                expected_policies=PASSTHROUGH,
                expected_max_threads=16,
            ),
            id="subscription referrer",
        ),
    ],
)
def test_us_eap_policies(case: ResolveCase) -> None:
    policies, max_threads = _resolve(case.target, case.resource, _tenant(case.referrer))
    assert policies == case.expected_policies
    assert max_threads == case.expected_max_threads


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            ResolveCase(
                target="us",
                resource="functions",
                expected_policies=PASSTHROUGH,
                expected_max_threads=1,
            ),
            id="functions",
        ),
        pytest.param(
            ResolveCase(
                target="us",
                resource="functions",
                referrer=SUBSCRIPTION_REFERRER,
                expected_policies=PASSTHROUGH,
                expected_max_threads=1,
            ),
            id="functions subscription referrer",
        ),
        *(
            pytest.param(
                ResolveCase(
                    target="us",
                    resource=storage,
                    expected_policies=PASSTHROUGH,
                    expected_max_threads=16,
                ),
                id=storage,
            )
            for storage in OUTCOMES_STORAGES
        ),
    ],
)
def test_us_max_threads_only_storages(case: ResolveCase) -> None:
    policies, max_threads = _resolve(case.target, case.resource, _tenant(case.referrer))
    assert policies == case.expected_policies
    assert max_threads == case.expected_max_threads


@pytest.mark.parametrize("storage", REMOVED_US_STORAGES)
def test_us_removed_storages_use_defaults(storage: str) -> None:
    policies, max_threads = _resolve("us", storage, _tenant())
    assert policies == PASSTHROUGH
    assert max_threads == DEFAULT_MAX_THREADS


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            ResolveCase(
                target="de",
                resource="EAP",
                expected_policies=EAP_NEVER,
                expected_max_threads=16,
            ),
            id="default referrer",
        ),
        pytest.param(
            ResolveCase(
                target="de",
                resource="EAP",
                referrer=SUBSCRIPTION_REFERRER,
                expected_policies=PASSTHROUGH,
                expected_max_threads=16,
            ),
            id="subscription referrer",
        ),
    ],
)
def test_de_eap_policies(case: ResolveCase) -> None:
    policies, max_threads = _resolve(case.target, case.resource, _tenant(case.referrer))
    assert policies == case.expected_policies
    assert max_threads == case.expected_max_threads


@pytest.mark.parametrize(
    "storage", ["errors", "errors_ro", "discover", "search_issues", "outcomes_raw"]
)
def test_de_removed_storages_use_defaults(storage: str) -> None:
    policies, max_threads = _resolve("de", storage, _tenant())
    assert policies == PASSTHROUGH
    assert max_threads == DEFAULT_MAX_THREADS


def test_s4s2_eap_sets_only_max_threads() -> None:
    policies, max_threads = _resolve("s4s2", "EAP", _tenant())
    assert policies == PASSTHROUGH
    assert max_threads == 64


@pytest.mark.parametrize("storage", ["eap_items", "errors", "outcomes_raw"])
def test_s4s2_other_storages_use_defaults(storage: str) -> None:
    policies, max_threads = _resolve("s4s2", storage, _tenant())
    assert policies == PASSTHROUGH
    assert max_threads == DEFAULT_MAX_THREADS


@pytest.mark.parametrize("storage", ["EAP", "errors", "errors_ro", "outcomes_raw"])
def test_single_tenant_storages_use_defaults(storage: str) -> None:
    policies, max_threads = _resolve("single_tenant", storage, _tenant())
    assert policies == PASSTHROUGH
    assert max_threads == DEFAULT_MAX_THREADS


# EAP routing: downsampling and max_threads under mocked cluster load.


@dataclass(frozen=True, kw_only=True)
class RouteCase:
    target: str
    load: LoadInfo | None
    referrer: str = REFERRER
    expected_tier: Tier
    expected_max_threads: int


@pytest.mark.redis_db
@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            RouteCase(
                target="us", load=_load(50), expected_tier=Tier.TIER_1, expected_max_threads=16
            ),
            id="under downsample threshold",
        ),
        pytest.param(
            RouteCase(
                target="us", load=_load(150), expected_tier=Tier.TIER_8, expected_max_threads=16
            ),
            id="over downsample threshold",
        ),
        pytest.param(
            RouteCase(
                target="us", load=_load(500), expected_tier=Tier.TIER_8, expected_max_threads=16
            ),
            id="over reject threshold",
        ),
        pytest.param(
            RouteCase(target="us", load=None, expected_tier=Tier.TIER_1, expected_max_threads=16),
            id="no load info",
        ),
        pytest.param(
            RouteCase(
                target="us",
                load=_load(500),
                referrer=AUTH_TOKEN_REFERRER,
                expected_tier=Tier.TIER_8,
                expected_max_threads=16,
            ),
            id="auth-token referrer over downsample threshold",
        ),
    ],
)
def test_us_eap_downsamples_by_load(case: RouteCase) -> None:
    decision = _route(case.target, case.load, case.referrer)
    assert decision.can_run is True
    assert decision.tier == case.expected_tier
    assert decision.is_downsampled is (case.expected_tier != Tier.TIER_1)
    assert decision.clickhouse_settings["max_threads"] == case.expected_max_threads
    assert "max_bytes_to_read" not in decision.clickhouse_settings


@pytest.mark.redis_db
@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            RouteCase(
                target="de", load=_load(40), expected_tier=Tier.TIER_1, expected_max_threads=16
            ),
            id="under downsample threshold",
        ),
        pytest.param(
            RouteCase(
                target="de", load=_load(60), expected_tier=Tier.TIER_8, expected_max_threads=16
            ),
            id="over downsample threshold",
        ),
    ],
)
def test_de_eap_downsamples_by_load(case: RouteCase) -> None:
    decision = _route(case.target, case.load, case.referrer)
    assert decision.can_run is True
    assert decision.tier == case.expected_tier
    assert decision.is_downsampled is (case.expected_tier != Tier.TIER_1)
    assert decision.clickhouse_settings["max_threads"] == case.expected_max_threads


@pytest.mark.redis_db
@pytest.mark.parametrize("target", ["us", "de"])
def test_eap_subscriptions_never_downsample(target: str) -> None:
    decision = _route(target, _load(500), SUBSCRIPTION_REFERRER)
    assert decision.can_run is True
    assert decision.tier == Tier.TIER_1
    assert decision.is_downsampled is False
    assert decision.clickhouse_settings["max_threads"] == 16


@pytest.mark.redis_db
@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            RouteCase(
                target="s4s2", load=_load(500), expected_tier=Tier.TIER_1, expected_max_threads=64
            ),
            id="s4s2",
        ),
        pytest.param(
            RouteCase(
                target="single_tenant",
                load=_load(500),
                expected_tier=Tier.TIER_1,
                expected_max_threads=DEFAULT_MAX_THREADS,
            ),
            id="single_tenant",
        ),
    ],
)
def test_eap_without_thresholds_never_downsamples(case: RouteCase) -> None:
    decision = _route(case.target, case.load, case.referrer)
    assert decision.can_run is True
    assert decision.tier == case.expected_tier
    assert decision.is_downsampled is False
    assert decision.clickhouse_settings["max_threads"] == case.expected_max_threads


# The one enforced policy: us EAP, api.auth-token.events, 20 TB per org + referrer.


@pytest.mark.redis_db
def test_us_auth_token_referrer_rejects_over_20tb_even_when_idle() -> None:
    _scan_eap("us", _tenant(AUTH_TOKEN_REFERRER), 21 * TB)

    decision = _route("us", _load(1), AUTH_TOKEN_REFERRER)

    assert decision.can_run is False
    assert decision.clickhouse_settings["max_threads"] == 0


@pytest.mark.redis_db
def test_us_auth_token_rejection_does_not_affect_other_referrers() -> None:
    _scan_eap("us", _tenant(AUTH_TOKEN_REFERRER), 21 * TB)

    decision = _route("us", _load(1), REFERRER)

    assert decision.can_run is True
    assert decision.clickhouse_settings["max_threads"] == 16


@pytest.mark.redis_db
def test_us_auth_token_referrer_under_20tb_runs() -> None:
    _scan_eap("us", _tenant(AUTH_TOKEN_REFERRER), 19 * TB)

    decision = _route("us", _load(1), AUTH_TOKEN_REFERRER)

    assert decision.can_run is True
    assert decision.clickhouse_settings["max_threads"] == 16


# SnQL path: storages queried outside EAP RPC.


@dataclass(frozen=True, kw_only=True)
class SnqlCase:
    target: str
    storage: str
    expected_max_threads: int


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            SnqlCase(target="us", storage="functions", expected_max_threads=1),
            id="functions",
        ),
        *(
            pytest.param(
                SnqlCase(target="us", storage=storage, expected_max_threads=16),
                id=storage,
            )
            for storage in OUTCOMES_STORAGES
        ),
    ],
)
def test_snql_us_max_threads_only_storages(case: SnqlCase) -> None:
    stats, query_settings = _apply_snql_quota(case.target, case.storage)

    assert stats["quota_allowance"]["summary"]["is_rejected"] is False
    quota = query_settings.get_resource_quota()
    assert quota is not None
    assert quota.max_threads == case.expected_max_threads


@pytest.mark.parametrize(
    "case",
    [
        *(
            pytest.param(
                SnqlCase(target="us", storage=storage, expected_max_threads=DEFAULT_MAX_THREADS),
                id=f"us {storage}",
            )
            for storage in ["errors", "errors_ro", "replays", "transactions", "metrics_counters"]
        ),
        pytest.param(
            SnqlCase(target="de", storage="errors", expected_max_threads=DEFAULT_MAX_THREADS),
            id="de errors",
        ),
        pytest.param(
            SnqlCase(
                target="s4s2", storage="outcomes_raw", expected_max_threads=DEFAULT_MAX_THREADS
            ),
            id="s4s2 outcomes_raw",
        ),
        pytest.param(
            SnqlCase(
                target="single_tenant", storage="errors", expected_max_threads=DEFAULT_MAX_THREADS
            ),
            id="single_tenant errors",
        ),
    ],
)
def test_snql_removed_storages_use_default_max_threads(case: SnqlCase) -> None:
    stats, query_settings = _apply_snql_quota(case.target, case.storage)

    assert stats["quota_allowance"]["summary"]["is_rejected"] is False
    quota = query_settings.get_resource_quota()
    assert quota is not None
    assert quota.max_threads == case.expected_max_threads
