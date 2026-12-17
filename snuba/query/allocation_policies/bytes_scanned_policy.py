from __future__ import annotations

import time
from abc import abstractmethod
from collections.abc import Mapping
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from sentry_redis_tools.sliding_windows_rate_limiter import (
    GrantedQuota,
    Quota,
    RedisSlidingWindowRateLimiter,
    RequestedQuota,
)

from snuba.clickhouse.error_codes import ErrorCodes
from snuba.clickhouse.errors import ClickhouseError
from snuba.configs.configuration import Configuration, ResourceIdentifier
from snuba.query.allocation_policies import (
    CROSS_ORG_SUGGESTION,
    NO_SUGGESTION,
    AllocationPolicy,
    InvalidTenantsForAllocationPolicy,
    QueryResultOrError,
    QuotaAllowance,
)
from snuba.redis import RedisClientKey, get_redis_client

if TYPE_CHECKING:
    from snuba.web.rpc.storage_routing.routing_strategies.storage_routing import RoutingContext

_RATE_LIMITER = RedisSlidingWindowRateLimiter(get_redis_client(RedisClientKey.RATE_LIMITER))

TERABYTE = 10**12
DEFAULT_LIMIT = int(4 * TERABYTE)
DEFAULT_TIMEOUT_PENALTY = 0.008
DEFAULT_TIME_WINDOW_MINUTES = 10
WINDOW_GRANULARITY_SECONDS = 60


class Enforce(StrEnum):
    ALWAYS = "always"
    PARDON = "pardon"
    NEVER = "never"

    @property
    def is_enforced(self) -> bool:
        return self in (Enforce.ALWAYS, Enforce.PARDON)

    @property
    def is_pardonable(self) -> bool:
        """Whether a rejection goes through the idle-pardon check.

        Includes NEVER: the policy never rejects, but we still run the check so
        its rejections are recorded as pardoned or rejected, which shows how
        much load it would turn away if we enforced it.
        """
        return self in (Enforce.PARDON, Enforce.NEVER)


class BytesScannedPolicy(AllocationPolicy):
    """Rejects queries once a key has scanned `limit` bytes in a sliding `time_window_minutes`.

    Config names a Per*Policy subclass, which picks the key.

    - limit: bytes allowed per key.
    - enforce: always | pardon (runs while load is under thresholds.reject) | never.
    - time_window_minutes: sliding window length, in minutes.
    - timeout_penalty: share of `limit` counted per timed out query.
    """

    def __init__(
        self,
        storage_key: ResourceIdentifier,
        *,
        limit: int = DEFAULT_LIMIT,
        enforce: Enforce | str = Enforce.ALWAYS,
        thresholds: Mapping[str, Mapping[str, float]] | None = None,
        time_window_minutes: int = DEFAULT_TIME_WINDOW_MINUTES,
        timeout_penalty: float = DEFAULT_TIMEOUT_PENALTY,
        **kwargs: Any,
    ) -> None:
        super().__init__(storage_key, thresholds=thresholds, **kwargs)
        self._limit = limit
        self._enforce = Enforce(enforce)
        self._time_window_minutes = time_window_minutes
        self._timeout_penalty = timeout_penalty

    @abstractmethod
    def _key(self, tenant_ids: dict[str, str | int]) -> str:
        raise NotImplementedError

    def _tenant(self, tenant_ids: dict[str, str | int], field: str) -> str | int:
        value = tenant_ids.get(field)
        if value is None:
            raise InvalidTenantsForAllocationPolicy.from_args(
                tenant_ids, type(self).__name__, f"needs {field}"
            )
        return value

    @property
    def suggestion(self) -> str:
        return (
            "This organization/referrer scanned too many bytes in the last "
            f"{self._time_window_minutes} minutes. "
            "This usually means a feature is querying inefficiently or is being abused."
        )

    # Refactor once the old dynamic policy config is removed.
    def _additional_config_definitions(self) -> list[Configuration]:
        return []

    @property
    def is_enforced(self) -> bool:
        return self._enforce.is_enforced

    @property
    def is_pardonable(self) -> bool:
        return self._enforce.is_pardonable

    def _quota(self, key: str) -> Quota:
        return Quota(
            window_seconds=self._time_window_minutes * 60,
            granularity_seconds=WINDOW_GRANULARITY_SECONDS,
            limit=self._limit,
            # component_name() is unique per storage and class. The window is in the
            # prefix so blocks with different windows on one key never share a counter.
            prefix_override=f"{self.component_name()}-{self._time_window_minutes}m-{key}",
        )

    # Abstract hook of the old AllocationPolicy base. Refactor once the old dynamic
    # policy config is removed.
    def _get_quota_allowance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        routing_context: RoutingContext | None,
    ) -> QuotaAllowance:
        if self.is_cross_org_query(tenant_ids):
            # Cross-org queries have no single org to count against.
            return self._allowance(
                can_run=True,
                used=0,
                explanation={"reason": "cross_org_query"},
                suggestion=CROSS_ORG_SUGGESTION,
            )

        key = self._key(tenant_ids)
        # Requesting the full limit only reads what is left; nothing is used up here.
        _, granted = _RATE_LIMITER.check_within_quotas(
            [RequestedQuota(self.component_name(), self._limit, [self._quota(key)])]
        )
        used = self._limit - int(granted[0].granted)
        can_run = used < self._limit
        return self._allowance(
            can_run=can_run,
            used=used,
            explanation={
                "reason": "within_limit"
                if can_run
                else f"{key} is at {used} of its {self._limit} bytes limit"
            },
            suggestion=NO_SUGGESTION if can_run else self.suggestion,
        )

    # Abstract hook of the old AllocationPolicy base. Refactor once the old dynamic
    # policy config is removed.
    def _update_quota_balance(
        self,
        tenant_ids: dict[str, str | int],
        query_id: str,
        result_or_error: QueryResultOrError,
    ) -> int:
        if self.is_cross_org_query(tenant_ids):
            return 0
        key = self._key(tenant_ids)
        bytes_scanned = self._bytes_scanned(result_or_error)
        if bytes_scanned <= 0:
            return 0
        request_name = self.component_name()
        # The query already ran, so record what it scanned as granted.
        _RATE_LIMITER.use_quotas(
            [RequestedQuota(request_name, bytes_scanned, [self._quota(key)])],
            grants=[GrantedQuota(request_name, granted=bytes_scanned, reached_quotas=[])],
            timestamp=int(time.time()),
        )
        return bytes_scanned

    def _bytes_scanned(self, result_or_error: QueryResultOrError) -> int:
        if _is_timeout(result_or_error.error):
            # A timed-out query reports no bytes, so it counts as a share of the limit.
            return int(self._limit * self._timeout_penalty)
        if result_or_error.error or result_or_error.query_result is None:
            return 0
        profile = result_or_error.query_result.result.get("profile") or {}
        return int(profile.get("progress_bytes") or 0)

    def _allowance(
        self, *, can_run: bool, used: int, explanation: dict[str, Any], suggestion: str
    ) -> QuotaAllowance:
        return QuotaAllowance(
            can_run=can_run,
            explanation=explanation,
            is_throttled=False,
            throttle_threshold=self._limit,
            rejection_threshold=self._limit,
            quota_used=used,
            quota_unit="bytes",
            suggestion=suggestion,
        )


def _is_timeout(error: Exception | None) -> bool:
    cause = error.__cause__ if error else None
    return isinstance(cause, ClickhouseError) and cause.code == ErrorCodes.TIMEOUT_EXCEEDED


class BytesScannedPerOrgPolicy(BytesScannedPolicy):
    """One counter per organization, across all its referrers."""

    def _key(self, tenant_ids: dict[str, str | int]) -> str:
        return f"org:{self._tenant(tenant_ids, 'organization_id')}"


class BytesScannedPerRefPolicy(BytesScannedPolicy):
    """One counter per referrer, shared by all organizations."""

    def _key(self, tenant_ids: dict[str, str | int]) -> str:
        return f"ref:{self._tenant(tenant_ids, 'referrer')}"


class BytesScannedPerOrgRefPolicy(BytesScannedPolicy):
    """One counter per organization and referrer."""

    def _key(self, tenant_ids: dict[str, str | int]) -> str:
        org = self._tenant(tenant_ids, "organization_id")
        ref = self._tenant(tenant_ids, "referrer")
        return f"org:{org}|ref:{ref}"
