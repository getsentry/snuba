"""Give each pytest-xdist worker its own ClickHouse database and Redis.

Loaded with ``-p tests.xdist_isolation`` (see ``addopts`` in pyproject.toml), so
it runs before ``tests/conftest.py`` imports ``snuba.settings``. Settings read
these environment variables when they are imported, and subprocesses that
tests start (the CLI, the Rust consumer) inherit them.

Without xdist, or with ``-n 0``, this does nothing.
"""

import os

import pytest

# Single-node Redis has DBs 0-15. Serial runs use DBs 2-10 (settings_test.py).
_REDIS_BASE_DB = 2
# Worker N's Redis Cluster listens on REDIS_PORT + N * _REDIS_CLUSTER_PORT_STEP.
# Each cluster uses three consecutive ports (docker-compose.gcb.yml).
_REDIS_CLUSTER_PORT_STEP = 10


@pytest.hookimpl(tryfirst=True)
def pytest_load_initial_conftests() -> None:
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    if worker is None:
        return
    n = int(worker.removeprefix("gw"))

    # Every ClickHouse table, and the ZooKeeper path of every replicated table,
    # includes the database name, so workers never touch each other's tables.
    database = os.environ.get("CLICKHOUSE_DATABASE", "default")
    os.environ["CLICKHOUSE_DATABASE"] = f"{database}_gw{n}"

    # The redis_db fixture flushes every client. A Redis Cluster has only DB 0,
    # so each worker gets its own cluster; a single node gets one DB per worker.
    # Either way, all of a worker's clients share one keyspace, as they already
    # do on a cluster.
    if os.environ.get("USE_REDIS_CLUSTER", "0") != "0":
        port = int(os.environ.get("REDIS_PORT", 6379))
        os.environ["REDIS_PORT"] = str(port + n * _REDIS_CLUSTER_PORT_STEP)
    else:
        db = _REDIS_BASE_DB + n
        if db > 15:
            raise RuntimeError(f"Redis has 16 DBs, too few for xdist worker gw{n}")
        os.environ["SNUBA_TEST_REDIS_DB"] = str(db)
