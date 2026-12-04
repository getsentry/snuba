from __future__ import annotations

from typing import Any

from snuba.configs.configuration import ResourceIdentifier
from snuba.query.allocation_policies import (
    NO_SUGGESTION,
    AllocationPolicy,
    AllocationPolicyViolations,
    QueryResultOrError,
    QuotaAllowance,
)
from snuba.state.rate_limit import (
    RateLimitParameters,
    rate_limit_finish_request,
    rate_limit_start_request,
)

DEFAULT_LIMIT = 22
# Only the concurrent count is used, so finished queries need not be kept.
RATE_HISTORY_S = 1
SHARD_FACTOR = 1
QUOTA_UNIT = "concurrent_queries"


class ConcurrentQueriesPolicy(AllocationPolicy):
    """Rejects a query when above `limit` queries running per `key`.

    Config names a Per*Policy subclass, which picks the key. Settings come only from
    the allocation_policies match block, not configurable_component_overrides.
    """

    _quota_unit = QUOTA_UNIT

    def __init__(
        self, storage_key: ResourceIdentifier, *, limit: int = DEFAULT_LIMIT, **kwargs: Any
    ) -> None:
        super().__init__(storage_key, limit=limit, **kwargs)

    @property
    def suggestion(self) -> str:
        return (
            "This organization/referrer has too many queries running at once. "
            "This usually means a feature is querying inefficiently or is being abused."
        )

    def _check(self, key: str, query_id: str) -> QuotaAllowance:
        # Registers the query as running. The count includes it, and is -1 (runs)
        # when Redis fails.
        running = rate_limit_start_request(
            RateLimitParameters(
                self.component_name(),
                bucket=key,
                per_second_limit=None,
                concurrent_limit=self._limit,
            ),
            query_id,
            RATE_HISTORY_S,
            SHARD_FACTOR,
            f"{self.component_name()}:",
        ).concurrent
        if running <= self._limit:
            return self._allowance(
                can_run=True, used=running, reason="within_limit", suggestion=NO_SUGGESTION
            )
        return self._allowance(
            can_run=False,
            used=running,
            reason=f"{key} has {running} of its {self._limit} concurrent queries running",
            suggestion=self.suggestion,
        )

    def _record(self, key: str, query_id: str, result_or_error: QueryResultOrError) -> None:
        # Removes the query from the running set. A rejected query is dropped
        # entirely; a finished one is kept at its start time.
        was_rejected = result_or_error.error is not None and isinstance(
            result_or_error.error.__cause__, AllocationPolicyViolations
        )
        rate_limit_finish_request(
            RateLimitParameters(
                self.component_name(),
                bucket=key,
                per_second_limit=None,
                concurrent_limit=self._limit,
            ),
            query_id,
            SHARD_FACTOR,
            was_rejected,
            f"{self.component_name()}:",
        )


class ConcurrentQueriesPerOrgPolicy(ConcurrentQueriesPolicy):
    """One count per organization, across all its referrers."""

    _key_fields = ("organization_id",)


class ConcurrentQueriesPerRefPolicy(ConcurrentQueriesPolicy):
    """One count per referrer, shared by all organizations."""

    _key_fields = ("referrer",)


class ConcurrentQueriesPerOrgRefPolicy(ConcurrentQueriesPolicy):
    """One count per organization and referrer."""

    _key_fields = ("organization_id", "referrer")
