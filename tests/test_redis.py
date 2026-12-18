from types import SimpleNamespace
from typing import Any

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import RedisClusterException

from snuba import redis


def test_retry_init() -> None:
    fails_left = 2

    @redis._retry(2)
    def my_bad_function() -> int:
        nonlocal fails_left
        fails_left -= 1
        if fails_left > 0:
            raise RedisClusterException("All slots are not covered after query all startup_nodes.")
        return 1

    assert my_bad_function() == 1


def test_lazy_client_connects_on_first_use() -> None:
    connects = 0

    def connect() -> Any:
        nonlocal connects
        connects += 1
        return SimpleNamespace(get=lambda key: f"value:{key}")

    client = redis.LazyRedisClient(connect, retry_interval=10)
    assert connects == 0

    assert client.get("a") == "value:a"
    assert client.get("b") == "value:b"
    assert connects == 1


def test_lazy_client_retries_after_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    now = 100.0
    monkeypatch.setattr("snuba.redis.time.monotonic", lambda: now)
    connects = 0

    def connect() -> Any:
        nonlocal connects
        connects += 1
        if connects == 1:
            raise RedisClusterException("Redis Cluster cannot be connected.")
        return SimpleNamespace(get=lambda key: "value")

    client = redis.LazyRedisClient(connect, retry_interval=10)

    with pytest.raises(RedisClusterException):
        client.get("a")

    now = 105.0
    with pytest.raises(RedisConnectionError):
        client.get("a")
    assert connects == 1

    now = 110.0
    assert client.get("a") == "value"
    assert connects == 2
