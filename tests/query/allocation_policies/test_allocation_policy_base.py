from __future__ import annotations

from unittest import mock

import pytest

from snuba.clusters.load_info import LoadInfo
from snuba.datasets.storages.storage_key import StorageKey
from snuba.query.allocation_policies import (
    MAX_THRESHOLD,
    NO_SUGGESTION,
    NO_UNITS,
    AllocationPolicy,
    InvalidTenantsForAllocationPolicy,
    PassthroughPolicy,
    QueryResultOrError,
    QuotaAllowance,
)
from snuba.utils.metrics.backends.testing import get_recorded_metric_calls


def test_eq() -> None:
    class SomeAllocationPolicy(PassthroughPolicy):
        pass

    assert PassthroughPolicy(
        StorageKey("something"),
    ) == PassthroughPolicy(
        StorageKey("something"),
    )

    assert PassthroughPolicy(
        StorageKey("something"),
    ) != SomeAllocationPolicy(
        StorageKey("something"),
    )


@pytest.mark.redis_db
def test_passthrough_allows_queries() -> None:
    policy = PassthroughPolicy(StorageKey("something"), max_threads=420)
    assert policy.get_quota_allowance({}, "deadbeef").can_run
    assert policy.get_quota_allowance({}, "deadbeef").max_threads == 420


class RejectingEverythingAllocationPolicy(PassthroughPolicy):
    def _get_quota_allowance(
        self, tenant_ids: dict[str, str | int], query_id: str
    ) -> QuotaAllowance:
        return QuotaAllowance(
            can_run=False,
            max_threads=0,
            explanation={},
            rejection_threshold=MAX_THRESHOLD,
            quota_used=0,
            quota_unit=NO_UNITS,
            suggestion=NO_SUGGESTION,
        )


class BadlyWrittenAllocationPolicy(PassthroughPolicy):
    def _get_quota_allowance(
        self, tenant_ids: dict[str, str | int], query_id: str
    ) -> QuotaAllowance:
        raise AttributeError("You messed up!")

    def _update_quota_balance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        result_or_error: QueryResultOrError,
    ) -> None:
        raise ValueError("you messed up AGAIN")


class InvalidTenantAllocationPolicy(PassthroughPolicy):
    def _get_quota_allowance(self, tenant_ids: dict[str, str | int], query_id: str):
        raise InvalidTenantsForAllocationPolicy.from_args(tenant_ids, self.__class__.__name__)

    def _update_quota_balance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        result_or_error: QueryResultOrError,
    ):
        raise InvalidTenantsForAllocationPolicy.from_args(tenant_ids, self.__class__.__name__)


def test_passes_through_on_error() -> None:
    with pytest.raises(AttributeError):
        BadlyWrittenAllocationPolicy(StorageKey("something")).get_quota_allowance(
            {}, query_id="deadbeef"
        )

    with pytest.raises(ValueError):
        BadlyWrittenAllocationPolicy(StorageKey("something")).update_quota_balance(
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
        )

    # should not raise even though the implementation is buggy (this is the production setting)
    with mock.patch("snuba.settings.RAISE_ON_ALLOCATION_POLICY_FAILURES", False):
        assert (
            BadlyWrittenAllocationPolicy(StorageKey("something"))
            .get_quota_allowance({}, query_id="deadbeef")
            .can_run
        )

        BadlyWrittenAllocationPolicy(StorageKey("something")).update_quota_balance(
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
            None,  # type: ignore[arg-type]
        )

        assert (
            not InvalidTenantAllocationPolicy(StorageKey("Something"))
            .get_quota_allowance({"some": "tenant"}, "12345")
            .can_run
        )

        InvalidTenantAllocationPolicy(StorageKey("Something")).update_quota_balance(
            {"some": "tenant"},
            "12345",
            None,  # type: ignore[arg-type]
        )


@pytest.mark.parametrize(
    "enforce, is_enforced, is_pardonable",
    [
        ("always", True, False),
        ("pardon", True, True),
        ("never", False, False),
    ],
)
def test_enforce_and_max_threads_from_constructor(
    enforce: str, is_enforced: bool, is_pardonable: bool
) -> None:
    policy = PassthroughPolicy(StorageKey("some_storage"), enforce=enforce, max_threads=4)
    assert policy.is_enforced is is_enforced
    assert policy.is_pardonable is is_pardonable
    assert policy.max_threads == 4


def test_enforce_and_max_threads_defaults() -> None:
    policy = PassthroughPolicy(StorageKey("some_storage"))
    assert policy.is_enforced is True
    assert policy.is_pardonable is False
    assert policy.max_threads == 10


@pytest.mark.redis_db
def test_is_not_enforced() -> None:
    MAX_THREADS = 100

    def build(enforce: str) -> AllocationPolicy:
        return RejectingEverythingAllocationPolicy(
            StorageKey("some_storage"), enforce=enforce, max_threads=MAX_THREADS
        )

    reject_policy = build("always")
    tenant_ids: dict[str, int | str] = {
        "organization_id": 123,
        "referrer": "some_referrer",
    }
    quota_allowance = reject_policy.get_quota_allowance(tenant_ids, "deadbeef")
    assert not quota_allowance.can_run and quota_allowance.max_threads == 0

    # policy not enforced so we don't reject the query
    build("never").get_quota_allowance(tenant_ids, "deadbeef")

    rejected_metrics = get_recorded_metric_calls(
        "increment", "allocation_policy.db_request_rejected"
    )
    assert len(rejected_metrics) == 2
    assert rejected_metrics[0].tags["policy_class"] == "RejectingEverythingAllocationPolicy"
    assert rejected_metrics[0].tags["is_enforced"] == "True"
    assert rejected_metrics[0].tags["org_id"] == "123"
    assert rejected_metrics[0].tags["project_id"] == "no_project_id"
    assert rejected_metrics[1].tags["is_enforced"] == "False"


@pytest.mark.redis_db
def test_is_pardonable_overrides_can_run_when_idle() -> None:
    reject_policy = RejectingEverythingAllocationPolicy(
        StorageKey("some_storage"),
        enforce="pardon",
        thresholds={"reject": {"cluster_load": 0.0, "concurrent_queries": 0.0}},
    )
    tenant_ids: dict[str, int | str] = {
        "organization_id": 123,
        "referrer": "some_referrer",
    }
    idle = LoadInfo(cluster_load=0.0, concurrent_queries=0)
    # No load info => rejected; idle load within thresholds => pardoned, which runs
    # with the policy's full max_threads.
    assert reject_policy.get_quota_allowance(tenant_ids, "deadbeef").can_run is False
    pardoned = reject_policy.get_quota_allowance(tenant_ids, "deadbeef", idle)
    assert pardoned.can_run is True
    assert pardoned.max_threads == reject_policy.max_threads
    assert pardoned.explanation["idle_pardon"] == idle.to_dict()

    pardoned_metrics = get_recorded_metric_calls(
        "increment", "allocation_policy.db_request_pardoned"
    )
    assert pardoned_metrics is not None
    assert len(pardoned_metrics) == 1
    assert pardoned_metrics[0].tags["org_id"] == "123"
    rejected_metrics = get_recorded_metric_calls(
        "increment", "allocation_policy.db_request_rejected"
    )
    assert rejected_metrics is not None
    assert len(rejected_metrics) == 1


@pytest.mark.redis_db
def test_idle_pardons_without_reject_thresholds() -> None:
    reject_policy = RejectingEverythingAllocationPolicy(
        StorageKey("some_storage"),
        enforce="pardon",
    )
    idle = LoadInfo(cluster_load=0.0, concurrent_queries=0)
    allowance = reject_policy.get_quota_allowance(
        {"organization_id": 123, "referrer": "some_referrer"},
        "deadbeef",
        idle,
    )
    assert allowance.explanation["idle_pardon"] == idle.to_dict()
