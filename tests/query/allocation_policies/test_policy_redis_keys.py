"""Pins the Redis prefixes and keys the policies write to. Changing any of these
strings starts new counters in production, so a diff here needs a migration plan."""

from __future__ import annotations

from unittest import mock

import pytest
from sentry_redis_tools.sliding_windows_rate_limiter import GrantedQuota

from snuba.configs.configuration import ResourceIdentifier
from snuba.query.allocation_policies import AllocationPolicy, QueryResultOrError
from snuba.web import QueryResult

TENANT_IDS: dict[str, str | int] = {"organization_id": 1, "referrer": "some_referrer"}
RESULT = QueryResultOrError(
    query_result=QueryResult(
        result={"profile": {"progress_bytes": 5}},
        extra={"stats": {}, "sql": "", "experiments": {}},
    ),
    error=None,
)


def _build(name: str) -> AllocationPolicy:
    return AllocationPolicy.get_from_name(name)(ResourceIdentifier("EAP"))


@pytest.mark.parametrize(
    ("name", "prefix_override"),
    [
        ("BytesScannedPerOrgPolicy", "EAP.BytesScannedPerOrgPolicy-10m-org:1"),
        ("BytesScannedPerRefPolicy", "EAP.BytesScannedPerRefPolicy-10m-ref:some_referrer"),
        (
            "BytesScannedPerOrgRefPolicy",
            "EAP.BytesScannedPerOrgRefPolicy-10m-org:1|ref:some_referrer",
        ),
    ],
)
def test_bytes_scanned_keys(name: str, prefix_override: str) -> None:
    policy = _build(name)
    assert policy.component_name() == f"EAP.{name}"
    with mock.patch(
        "snuba.query.allocation_policies.bytes_scanned_policy._RATE_LIMITER"
    ) as limiter:
        limiter.check_within_quotas.return_value = (
            0,
            [GrantedQuota(f"EAP.{name}", granted=1, reached_quotas=[])],
        )
        policy.get_quota_allowance(TENANT_IDS, "deadbeef")
        policy.update_quota_balance(TENANT_IDS, "deadbeef", RESULT)

    for call in (limiter.check_within_quotas.call_args, limiter.use_quotas.call_args):
        (requested,) = call.args[0]
        assert requested.prefix == f"EAP.{name}"
        assert [q.prefix_override for q in requested.quotas] == [prefix_override]


@pytest.mark.parametrize(
    ("name", "bucket"),
    [
        ("ConcurrentQueriesPerOrgPolicy", "org:1"),
        ("ConcurrentQueriesPerRefPolicy", "ref:some_referrer"),
        ("ConcurrentQueriesPerOrgRefPolicy", "org:1|ref:some_referrer"),
    ],
)
def test_concurrent_queries_keys(name: str, bucket: str) -> None:
    policy = _build(name)
    assert policy.component_name() == f"EAP.{name}"
    module = "snuba.query.allocation_policies.concurrent_queries_policy"
    with (
        mock.patch(f"{module}.rate_limit_start_request") as start,
        mock.patch(f"{module}.rate_limit_finish_request") as finish,
    ):
        start.return_value.concurrent = 1
        policy.get_quota_allowance(TENANT_IDS, "deadbeef")
        policy.update_quota_balance(TENANT_IDS, "deadbeef", RESULT)

    for call in (start.call_args, finish.call_args):
        params = call.args[0]
        assert params.rate_limit_name == f"EAP.{name}"
        assert params.bucket == bucket
        assert call.args[-1] == f"EAP.{name}:"
