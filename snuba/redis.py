from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Mapping
from enum import Enum
from functools import wraps
from typing import Any, TypeAlias, TypeVar, cast

from redis.cluster import ClusterNode, RedisCluster
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisClusterException
from sentry_redis_tools.failover_redis import FailoverRedis
from sentry_redis_tools.retrying_cluster import RetryingRedisCluster

from snuba import settings
from snuba.utils.serializable_exception import SerializableException

# We use FailoverRedis as our default redis client for single-node deployments,
# as its additions to StrictRedis are required to work correctly under GCP
# memorystore. In case it isn't memorystore, there's not much harm in using
# FailoverRedis anyway.
SingleNodeRedis = FailoverRedis

RedisClientType: TypeAlias = SingleNodeRedis | RedisCluster


class FailedClusterInitization(SerializableException):
    pass


KNOWN_TRANSIENT_INIT_FAILURE_MESSAGE = "All slots are not"

RedisInitFunction = TypeVar("RedisInitFunction", bound=Callable[..., Any])


def _retry(max_retries: int) -> Callable[[RedisInitFunction], RedisInitFunction]:
    def _retry_inner(func: RedisInitFunction) -> RedisInitFunction:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            retry_counter = 0
            while retry_counter < max_retries:
                try:
                    return func(*args, **kwargs)
                except RedisClusterException as e:
                    if KNOWN_TRANSIENT_INIT_FAILURE_MESSAGE in str(e):
                        # Exponentially increase the sleep starting from
                        # 0.5 seconds on each retry
                        sleep_duration = 0.5 * (2**retry_counter)
                        time.sleep(sleep_duration)
                        retry_counter += 1
                        continue
                    raise
            raise FailedClusterInitization("Init failed")

        return cast(RedisInitFunction, wrapper)

    return _retry_inner


@_retry(max_retries=settings.REDIS_INIT_MAX_RETRIES)
def _initialize_redis_cluster(config: settings.RedisClusterConfig) -> RedisClientType:
    if config["use_redis_cluster"]:
        startup_nodes = config["cluster_startup_nodes"]
        if startup_nodes is None:
            startup_nodes = [{"host": config["host"], "port": config["port"]}]
        startup_cluster_nodes = [ClusterNode(n["host"], n["port"]) for n in startup_nodes]
        return RetryingRedisCluster(
            startup_nodes=startup_cluster_nodes,
            socket_keepalive=True,
            password=config["password"],
            max_connections_per_node=True,
            reinitialize_steps=config["reinitialize_steps"],
            socket_timeout=config.get("socket_timeout", settings.REDIS_SOCKET_TIMEOUT),
        )
    return SingleNodeRedis(
        _retries=2,
        _backoff_max=3,
        host=config["host"],
        port=config["port"],
        password=config["password"],
        db=config["db"],
        ssl=config.get("ssl", False),
        socket_keepalive=True,
        socket_timeout=config.get("socket_timeout", settings.REDIS_SOCKET_TIMEOUT),
    )


_default_redis_client: RedisClientType = _initialize_redis_cluster(
    {
        "use_redis_cluster": settings.USE_REDIS_CLUSTER,
        "cluster_startup_nodes": settings.REDIS_CLUSTER_STARTUP_NODES,
        "host": settings.REDIS_HOST,
        "port": settings.REDIS_PORT,
        "password": settings.REDIS_PASSWORD,
        "db": settings.REDIS_DB,
        "ssl": settings.REDIS_SSL,
        "reinitialize_steps": settings.REDIS_REINITIALIZE_STEPS,
        "socket_timeout": settings.REDIS_SOCKET_TIMEOUT,
    }
)


def _initialize_specialized_redis_cluster(
    config: settings.RedisClusterConfig | None, **overrides: float
) -> RedisClientType:
    if config is None:
        return _default_redis_client
    for k, v in overrides.items():
        config[k] = v  # type: ignore[literal-required]
    return _initialize_redis_cluster(config)


class LazyRedisClient:
    """
    Connects to Redis on first use instead of at import.

    A Redis client connects when it is created. snuba creates its clients
    when snuba.redis is imported, so a Redis that cannot be reached at
    startup kills every granian worker. Use this class for a Redis that
    snuba can run without, such as the query cache.

    If a connection attempt fails, the next attempt waits for
    retry_interval seconds. Until then, and while another thread is
    connecting, each call raises RedisConnectionError at once. Callers
    already handle that error, and requests do not wait for a connect
    timeout each time.
    """

    def __init__(self, connect: Callable[[], RedisClientType], retry_interval: float) -> None:
        self._connect = connect
        self._retry_interval = retry_interval
        self._client: RedisClientType | None = None
        self._next_attempt_at = 0.0
        self._lock = threading.Lock()

    def get_connected_client(self) -> RedisClientType:
        client = self._client
        if client is not None:
            return client
        if time.monotonic() < self._next_attempt_at:
            raise RedisConnectionError("Redis is not connected, waiting to retry")
        if not self._lock.acquire(blocking=False):
            raise RedisConnectionError("Redis is not connected, another thread is connecting")
        try:
            if self._client is None:
                try:
                    self._client = self._connect()
                except Exception:
                    self._next_attempt_at = time.monotonic() + self._retry_interval
                    raise
            return self._client
        finally:
            self._lock.release()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.get_connected_client(), name)


class RedisClientKey(Enum):
    CACHE = "cache"
    RATE_LIMITER = "rate_limiter"
    SUBSCRIPTION_STORE = "subscription_store"
    REPLACEMENTS_STORE = "replacements_store"
    CONFIG = "config"
    OPTIMIZE = "optimize"
    ADMIN_AUTH = "admin_auth"
    MANUAL_JOBS = "manual_jobs"


_redis_clients: Mapping[RedisClientKey, RedisClientType | LazyRedisClient] = {
    RedisClientKey.CACHE: LazyRedisClient(
        lambda: _initialize_specialized_redis_cluster(
            settings.REDIS_CLUSTERS["cache"],
            # cache lookups above 1 second are not worth it to wait any longer
            socket_timeout=1,
        ),
        retry_interval=settings.REDIS_LAZY_CONNECT_RETRY_INTERVAL,
    ),
    RedisClientKey.RATE_LIMITER: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["rate_limiter"], socket_timeout=0.1
    ),
    RedisClientKey.SUBSCRIPTION_STORE: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["subscription_store"],
        # subscription store reads a large amount of data from redis and also does it on a regular schedule
        socket_timeout=30,
    ),
    RedisClientKey.REPLACEMENTS_STORE: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["replacements_store"], socket_timeout=1
    ),
    RedisClientKey.CONFIG: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["config"], socket_timeout=1
    ),
    RedisClientKey.OPTIMIZE: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["optimize"], socket_timeout=1
    ),
    RedisClientKey.ADMIN_AUTH: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["admin_auth"], socket_timeout=1
    ),
    RedisClientKey.MANUAL_JOBS: _initialize_specialized_redis_cluster(
        settings.REDIS_CLUSTERS["manual_jobs"], socket_timeout=1
    ),
}


def get_redis_client(name: RedisClientKey) -> RedisClientType:
    # A LazyRedisClient forwards every attribute to the client it connects.
    return cast(RedisClientType, _redis_clients[name])


def all_redis_clients() -> Iterable[RedisClientType]:
    return cast(Iterable[RedisClientType], _redis_clients.values())
