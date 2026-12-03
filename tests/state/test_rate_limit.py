from __future__ import annotations

import uuid
from unittest.mock import patch

import pytest

from snuba import state
from snuba.redis import RedisClientKey, get_redis_client
from snuba.state.rate_limit import (
    RateLimitParameters,
    RateLimitStats,
    rate_limit_finish_request,
    rate_limit_start_request,
)

PREFIX = "test-ratelimit:"
RATE_HISTORY_S = 3600


def _start(params: RateLimitParameters, query_id: str, shards: int = 1) -> RateLimitStats:
    return rate_limit_start_request(params, query_id, RATE_HISTORY_S, shards, PREFIX)


def _finish(
    params: RateLimitParameters, query_id: str, shards: int = 1, was_rate_limited: bool = False
) -> None:
    rate_limit_finish_request(params, query_id, shards, was_rate_limited, PREFIX)


@pytest.mark.redis_db
@pytest.mark.parametrize("shards", [1, 20])
def test_concurrent_count(shards: int) -> None:
    params = RateLimitParameters("foo", str(uuid.uuid4()), None, 1)
    assert _start(params, "q1", shards).concurrent == 1
    assert _start(params, "q2", shards).concurrent == 2
    _finish(params, "q1", shards)  # finished: moved back to its start time
    _finish(params, "q2", shards, was_rate_limited=True)  # rejected: removed
    assert _start(params, "q3", shards).concurrent == 1


def test_fails_open() -> None:
    params = RateLimitParameters("foo", "bar", None, 1)
    with patch("snuba.state.rate_limit.rds.pipeline") as pipeline:
        pipeline.return_value.__enter__.return_value.execute.side_effect = Exception("Boom!")
        assert _start(params, "q") == RateLimitStats(rate=-1, concurrent=-1)
        _finish(params, "q")  # logs and does not raise


@pytest.mark.redis_db
@pytest.mark.parametrize("shards", [1, 20])
def test_bucket_key_and_ttl(shards: int) -> None:
    params = RateLimitParameters("foo", "bar", None, 1)
    query_id = str(uuid.uuid4())
    shard = hash(query_id) % shards
    # Shard 0 has no suffix, for keys written before sharding existed.
    key = f"{PREFIX}bar" if shard == 0 else f"{PREFIX}bar:shard-{shard}"

    _start(params, query_id, shards)

    ttl = get_redis_client(RedisClientKey.RATE_LIMITER).ttl(key)
    assert 0 < ttl <= state.max_query_duration_s + RATE_HISTORY_S + 1
