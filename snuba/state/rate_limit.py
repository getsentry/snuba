from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, cast

from redis.exceptions import TimeoutError as RedisTimeoutError

from snuba import environment, state
from snuba.redis import RedisClientKey, get_redis_client
from snuba.utils.metrics.wrapper import MetricsWrapper
from snuba.utils.serializable_exception import SerializableException

logger = logging.getLogger("snuba.state.rate_limit")

TABLE_RATE_LIMIT_NAME = "table"

metrics = MetricsWrapper(environment.metrics, "api")

rds = get_redis_client(RedisClientKey.RATE_LIMITER)


@dataclass(frozen=True)
class RateLimitParameters:
    """
    The configuration object which defines all the needed properties to create
    a rate limit.
    """

    rate_limit_name: str
    bucket: str
    # Ignored: only concurrent queries are counted. Kept so call sites need no change.
    per_second_limit: float | None
    concurrent_limit: int | None


class RateLimitExceeded(SerializableException):
    """
    Exception thrown when the rate limit is exceeded. scope and name are
    additional parameters which are provided when the exception is raised.
    """

    @property
    def quota_allowance(self) -> dict[str, Any]:
        return cast(dict[str, Any], self.extra_data.get("quota_allowance", {}))


@dataclass(frozen=True)
class RateLimitStats:
    """
    The stats returned after the rate limit is run to tell the caller about the current
    number of concurrent requests. rate is always 0, or -1 when failing open.
    """

    rate: float
    concurrent: int


def _get_bucket_key(prefix: str, bucket: str, shard_id: int) -> str:
    shard_suffix = ""
    if shard_id > 0:
        # special case shard 0 so that it is backwards-compatible with the
        # previous version of this rate limiter that did not have a concept of
        # sharding.
        shard_suffix = f":shard-{shard_id}"

    return f"{prefix}{bucket}{shard_suffix}"


def rate_limit_start_request(
    rate_limit_params: RateLimitParameters,
    query_id: str,
    rate_history_sec: int,
    rate_limit_shard_factor: int,
    rate_limit_prefix: str,
    max_query_duration_s: int | None = None,
) -> RateLimitStats:
    """
    The first half of the rate limiting algorithm. This function is called before the thing
    you want to rate limit is run. Depends on rate_limit_finish_request to be called afterwards
    in order for rate limiting to work

    params:
        rate_limit_params: RateLimitParameters(rate_limit_name, bucket, per_second_limit, concurrent_limit)
        query_id: str
        rate_history_sec: int - How many seconds to retain completed queries before they are cleaned up
        rate_limit_shard_factor: int - How many shards to use for the rate limit buckets
        max_query_duration_s: how long we consider a query to be running before it is killed and cleaned up, defaults to state.max_query_duration_s

    Usage:

        >>> stats = rate_limit_start_request(rate_limit_params, query_id, rate_history_sec, rate_limit_shard_factor)
        >>> if stats.concurrent > rate_limit_params.concurrent_limit:
        >>>     # do what you gotta do

        >>> # after you're done with the thing you want to rate limit
        >>> rate_limit_finish_request(
        >>>    rate_limit_params, query_id, rate_history_sec, rate_limit_shard_factor, was_rate_limited=False)

    Implementation details:
        It uses one redis sorted set to keep track of running queries
        The following mapping is kept in redis:

            bucket: SortedSet([(timestamp1, query_id1), (timestamp2, query_id2) ...])


        Queries are thrown ahead in time when they start so we can count them
        as concurrent, and thrown back to their start time once they finish so
        they stop counting. See the comments for an example.

                   time >>----->
        +-----------------------------+--------------------------------+
        | historical query window     | currently executing queries    |
        +-----------------------------+--------------------------------+
                                      ^
                                     now

    """
    now = time.time()
    max_query_duration_s = max_query_duration_s or state.max_query_duration_s

    # Compute the set shard to which we should add and remove the query_id
    bucket_shard = hash(query_id) % rate_limit_shard_factor
    query_bucket = _get_bucket_key(rate_limit_prefix, rate_limit_params.bucket, bucket_shard)

    with rds.pipeline(transaction=False) as pipe:
        # cleanup old query timestamps past our retention window
        #
        # it is fine to only perform this cleanup for the shard of the current
        # query, because on average there will be many other queries that hit other
        # shards and perform cleanup there
        pipe.zremrangebyscore(query_bucket, "-inf", f"({now - rate_history_sec:f}")

        # Now for the tricky bit:
        # ======================
        # The query's *deadline* is added to the sorted set of timestamps, therefore
        # labeling its execution as in the future.

        # All queries with timestamps in the future are considered to be executing *right now*
        # Example:

        # now = 100
        # max_query_duration_s = 30
        # sorted_set (timestamps only for clarity) = [91, 94, 97, 103, 105, 130]

        # EXPLANATION:
        # ===========

        # queries that have finished running
        #      |
        #      v
        #  -----------              v--- the current query, vaulted into the future
        #  [91, 94, 97, 103, 105, 130]
        #               -------------- < - queries currently running
        #                                (how many queries are
        #                                   running concurrently; in this case 3)
        #              ^
        #              | current time
        pipe.zadd(query_bucket, {query_id: now + max_query_duration_s})

        # bump the expiration date of the entire set so that it roughly aligns with
        # the expiration date of the latest item.
        #
        # we do this in order to avoid leaking redis sets in the event that two
        # things occur at the same time:
        # 1. a bucket stops receiving requests (this can happen if a bucket
        #    corresponds to a deleted project id)
        # 2. a previous request to the same bucket was killed off so that the set
        #    has a dangling item (ie. a process was killed)
        #
        # the TTL is calculated as such:
        #
        # * in the previous zadd command, the last item is inserted with timestamp
        #   `now + max_query_duration_s`.
        # * the next query's zremrangebyscore would remove this item on `now +
        #   max_query_duration_s + rate_history_s` at the earliest.
        # * add +1 to account for rounding errors when casting to int
        pipe.expire(query_bucket, int(max_query_duration_s + rate_history_sec + 1))

        if rate_limit_params.concurrent_limit is not None:
            # count the amount queries in the "future" which tells us the amount
            # of concurrent queries
            for shard_i in range(rate_limit_shard_factor):
                bucket = _get_bucket_key(rate_limit_prefix, rate_limit_params.bucket, shard_i)
                pipe.zcount(bucket, f"({now:f}", "+inf")

        try:
            results = pipe.execute()
            pipe_results = iter(results)

            # skip zremrangebyscore, zadd and expire
            next(pipe_results)
            next(pipe_results)
            next(pipe_results)

            if rate_limit_params.concurrent_limit is not None:
                concurrent = sum(next(pipe_results) for _ in range(rate_limit_shard_factor))
            else:
                concurrent = 0
        except RedisTimeoutError:
            raise
        except StopIteration:
            metrics.increment(
                "rate_limit_fail_open",
                tags={"reason": "StopIteration", "func": "rate_limit_start_request"},
            )
            return RateLimitStats(rate=-1, concurrent=-1)
        except Exception as ex:
            # if something goes wrong, we don't want to block the request,
            # set the values such that they pass under any limit
            logger.exception(ex)
            return RateLimitStats(rate=-1, concurrent=-1)

    return RateLimitStats(rate=0.0, concurrent=concurrent)


def rate_limit_finish_request(
    rate_limit_params: RateLimitParameters,
    query_id: str,
    rate_limit_shard_factor: int,
    was_rate_limited: bool,
    rate_limit_prefix: str,
    max_query_duration_s: int | None = None,
) -> None:
    """Second half of rate limiting, called after the request is finished. See rate_limit_start_request for details"""
    bucket_shard = hash(query_id) % rate_limit_shard_factor
    query_bucket = _get_bucket_key(rate_limit_prefix, rate_limit_params.bucket, bucket_shard)
    max_query_duration_s = max_query_duration_s or state.max_query_duration_s

    try:
        with rds.pipeline() as pipe:
            if was_rate_limited:
                pipe.zrem(query_bucket, query_id)  # not allowed / not counted
                pipe.expire(query_bucket, max_query_duration_s)
                pipe.execute()
            else:
                # return the query to its start time, if the query_id was actually added.
                pipe.zincrby(query_bucket, -float(max_query_duration_s), query_id)
                pipe.expire(query_bucket, max_query_duration_s)
                pipe.execute()
    except RedisTimeoutError:
        raise
    except Exception as ex:
        logger.exception(ex)
