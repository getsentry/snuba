from __future__ import annotations

import time
from typing import Any

from sentry_redis_tools.sliding_windows_rate_limiter import (
    GrantedQuota,
    Quota,
    RedisSlidingWindowRateLimiter,
    RequestedQuota,
)

from snuba.clickhouse.error_codes import ErrorCodes
from snuba.clickhouse.errors import ClickhouseError
from snuba.configs.configuration import ResourceIdentifier
from snuba.query.allocation_policies import (
    NO_SUGGESTION,
    AllocationPolicy,
    QueryResultOrError,
    QuotaAllowance,
)
from snuba.redis import RedisClientKey, get_redis_client

_RATE_LIMITER = RedisSlidingWindowRateLimiter(get_redis_client(RedisClientKey.RATE_LIMITER))

TERABYTE = 10**12
DEFAULT_LIMIT = int(4 * TERABYTE)
DEFAULT_TIMEOUT_PENALTY = 0.008
DEFAULT_TIME_WINDOW_MINUTES = 10
WINDOW_GRANULARITY_SECONDS = 60


class BytesScannedPolicy(AllocationPolicy):
    """Rejects queries once a key has scanned `limit` bytes in a sliding `time_window_minutes`.

    Config names a Per*Policy subclass, which picks the key. Settings beyond the base ones:

    - time_window_minutes: sliding window length, in minutes.
    - timeout_penalty: share of `limit` counted per timed out query.
    """

    _quota_unit = "bytes"

    def __init__(
        self,
        storage_key: ResourceIdentifier,
        *,
        limit: int = DEFAULT_LIMIT,
        time_window_minutes: int = DEFAULT_TIME_WINDOW_MINUTES,
        timeout_penalty: float = DEFAULT_TIMEOUT_PENALTY,
        **kwargs: Any,
    ) -> None:
        super().__init__(storage_key, limit=limit, **kwargs)
        self._time_window_minutes = time_window_minutes
        self._timeout_penalty = timeout_penalty

    @property
    def suggestion(self) -> str:
        return (
            "This organization/referrer scanned too many bytes in the last "
            f"{self._time_window_minutes} minutes. "
            "This usually means a feature is querying inefficiently or is being abused."
        )

    def _quota(self, key: str) -> Quota:
        return Quota(
            window_seconds=self._time_window_minutes * 60,
            granularity_seconds=WINDOW_GRANULARITY_SECONDS,
            limit=self._limit,
            # component_name() is unique per storage and class. The window is in the
            # prefix so blocks with different windows on one key never share a counter.
            prefix_override=f"{self.component_name()}-{self._time_window_minutes}m-{key}",
        )

    def _check(self, key: str, query_id: str) -> QuotaAllowance:
        # Requesting the full limit only reads what is left; nothing is used up here.
        _, granted = _RATE_LIMITER.check_within_quotas(
            [RequestedQuota(self.component_name(), self._limit, [self._quota(key)])]
        )
        used = self._limit - int(granted[0].granted)
        if used < self._limit:
            return self._allowance(
                can_run=True, used=used, reason="within_limit", suggestion=NO_SUGGESTION
            )
        return self._allowance(
            can_run=False,
            used=used,
            reason=f"{key} is at {used} of its {self._limit} bytes limit",
            suggestion=self.suggestion,
        )

    def _record(self, key: str, query_id: str, result_or_error: QueryResultOrError) -> None:
        bytes_scanned = self._bytes_scanned(result_or_error)
        if bytes_scanned <= 0:
            return
        request_name = self.component_name()
        # The query already ran, so record what it scanned as granted.
        _RATE_LIMITER.use_quotas(
            [RequestedQuota(request_name, bytes_scanned, [self._quota(key)])],
            grants=[GrantedQuota(request_name, granted=bytes_scanned, reached_quotas=[])],
            timestamp=int(time.time()),
        )

    def _bytes_scanned(self, result_or_error: QueryResultOrError) -> int:
        if _is_timeout(result_or_error.error):
            # A timed-out query reports no bytes, so it counts as a share of the limit.
            return int(self._limit * self._timeout_penalty)
        if result_or_error.error or result_or_error.query_result is None:
            return 0
        profile = result_or_error.query_result.result.get("profile") or {}
        return int(profile.get("progress_bytes") or 0)


def _is_timeout(error: Exception | None) -> bool:
    cause = error.__cause__ if error else None
    return isinstance(cause, ClickhouseError) and cause.code == ErrorCodes.TIMEOUT_EXCEEDED


class BytesScannedPerOrgPolicy(BytesScannedPolicy):
    """One counter per organization, across all its referrers."""

    _key_fields = ("organization_id",)


class BytesScannedPerRefPolicy(BytesScannedPolicy):
    """One counter per referrer, shared by all organizations."""

    _key_fields = ("referrer",)


class BytesScannedPerOrgRefPolicy(BytesScannedPolicy):
    """One counter per organization and referrer."""

    _key_fields = ("organization_id", "referrer")
