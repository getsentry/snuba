import contextlib
import hashlib
import json
import os
import traceback
from collections.abc import Callable, Generator, Mapping, Sequence
from typing import (
    Any,
)

import pytest
from snuba_sdk.legacy import json_to_snql

from snuba import settings
from snuba.clickhouse.pool import ClickhousePool
from snuba.clusters.cluster import (
    ClickhouseClientSettings,
    ClickhouseCluster,
    ClickhouseNode,
    build_pool,
    get_cluster,
)
from snuba.clusters.storage_sets import StorageSetKey
from snuba.core.initialize import initialize_snuba
from snuba.datasets.factory import reset_dataset_factory
from snuba.datasets.schemas.tables import TableSchema, WritableTableSchema
from snuba.datasets.storages.factory import get_all_storage_keys, get_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.environment import setup_sentry
from snuba.migrations.groups import MigrationGroup
from snuba.redis import all_redis_clients

NodeTableCache = dict[tuple[ClickhouseCluster, ClickhouseNode], dict[str, str]]
CacheKey = frozenset[MigrationGroup] | None

DB_MIGRATIONS_CACHE: dict[CacheKey, NodeTableCache] = {}
CLUSTER_NODES_CACHE: dict[ClickhouseCluster, list[ClickhouseNode]] = {}
NODE_HAS_KEEPER_CACHE: dict[tuple[str, int], bool] = {}


def pytest_configure() -> None:
    """
    Set up the Sentry SDK to avoid errors hidden by configuration.
    Ensure the snuba_test database exists
    """
    assert settings.TESTING, "settings.TESTING is False, try `SNUBA_SETTINGS=test` or `make test`"

    # Point sentry-options at the in-repo schemas so init() reads the committed
    # schema regardless of how tests are launched. This must *override* any
    # inherited value rather than setdefault: the Docker image sets
    # SENTRY_OPTIONS_DIR=/etc/sentry-options (where production values are
    # mounted), which ships no schemas, so a setdefault() would be a no-op in
    # the test container and sentry_options.init() would fail with a SchemaError
    # (leaving the client uninitialized and breaking every override_options test).
    os.environ["SENTRY_OPTIONS_DIR"] = os.path.join(
        os.path.dirname(__file__), os.pardir, "sentry-options"
    )

    initialize_snuba()
    setup_sentry()
    initialize_snuba()


def _bootstrap_cluster_nodes(cluster: Mapping[str, Any]) -> list[ClickhouseNode]:
    """Resolve local + distributed nodes without requiring the target DB to exist.

    Multi-node discovery queries system.clusters. clickhouse-connect probes
    system.settings with the client database attached, so open that pool with
    database=None. Single-node clusters just return the configured query host.
    """
    host = cluster["host"]
    port = cluster["port"]
    user = cluster.get("user", "default")
    password = cluster.get("password", "")
    secure = cluster.get("secure", False)
    ca_certs = cluster.get("ca_certs")
    verify = cluster.get("verify")

    if cluster["single_node"]:
        return [ClickhouseNode(host, port)]

    from snuba.clusters.cluster import DEFAULT_CLICKHOUSE_HTTP_PORT

    discovery = build_pool(
        ClickhouseClientSettings.INTERNAL,
        ClickhouseNode(host, port),
        user,
        password,
        None,
        secure,
        ca_certs,
        verify,
    )
    seen: set[tuple[str, int, int | None, int | None]] = set()
    nodes: list[ClickhouseNode] = []
    for cluster_name in (
        cluster.get("cluster_name"),
        cluster.get("distributed_cluster_name"),
    ):
        if not cluster_name:
            continue
        rows = discovery.execute(
            "select host_name, port, shard_num, replica_num from system.clusters "
            "where cluster=%(cluster_name)s",
            {"cluster_name": cluster_name},
        ).results
        for host_name, _tcp_port, shard, replica in rows:
            key = (host_name, DEFAULT_CLICKHOUSE_HTTP_PORT, shard, replica)
            if key in seen:
                continue
            seen.add(key)
            nodes.append(
                ClickhouseNode(
                    host_name=host_name,
                    port=DEFAULT_CLICKHOUSE_HTTP_PORT,
                    shard=shard,
                    replica=replica,
                )
            )
    return nodes


@pytest.fixture(scope="session")
def create_databases() -> None:
    for cluster in settings.CLUSTERS:
        database_name = cluster["database"]
        user = cluster.get("user", "default")
        password = cluster.get("password", "")
        secure = cluster.get("secure", False)
        ca_certs = cluster.get("ca_certs")
        verify = cluster.get("verify")

        for node in _bootstrap_cluster_nodes(cluster):
            # CREATE/DROP DATABASE must not attach the target DB: it does not
            # exist yet, and clickhouse-connect probes it at client construction.
            connection = build_pool(
                ClickhouseClientSettings.MIGRATE,
                node,
                user,
                password,
                None,
                secure,
                ca_certs,
                verify,
            )
            connection.command(f"DROP DATABASE IF EXISTS {database_name};")
            connection.command(f"CREATE DATABASE {database_name};")


def pytest_collection_modifyitems(config: pytest.Config, items: list[Any]) -> None:
    # Optional CI sharding by a stable hash of the test file (keeps a file's tests together); inert unless SNUBA_TEST_SHARD_TOTAL > 1.
    total = int(os.environ.get("SNUBA_TEST_SHARD_TOTAL", "1"))
    if total > 1:
        shard = int(os.environ.get("SNUBA_TEST_SHARD", "0"))
        selected: list[Any] = []
        deselected: list[Any] = []
        for item in items:
            file_id = item.nodeid.split("::", 1)[0]
            digest = int(hashlib.md5(file_id.encode()).hexdigest(), 16)
            (selected if digest % total == shard else deselected).append(item)
        items[:] = selected
        config.hook.pytest_deselected(items=deselected)

    for item in items:
        if item.get_closest_marker("eap"):
            item.fixturenames.append("eap")
        elif item.get_closest_marker("events_db"):
            item.fixturenames.append("events_db")
        elif item.get_closest_marker("clickhouse_db"):
            item.fixturenames.append("clickhouse_db")
        elif item.get_closest_marker("custom_clickhouse_db"):
            item.fixturenames.append("custom_clickhouse_db")
        else:
            item.fixturenames.append("block_clickhouse_db")

        if item.get_closest_marker("redis_db"):
            item.fixturenames.append("redis_db")
        else:
            item.fixturenames.append("block_redis_db")


class BlockedObject:
    def __init__(self, message: str) -> None:
        self.__failures: list[list[str]] = []
        self.__message = message

    def snuba_test_teardown(self) -> None:
        if self.__failures:
            lines = "\n".join(self.__failures[0])
            pytest.fail(f"{self.__message}, stacktrace: \n{lines}")

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        # record stacktrace and print it during teardown so there's no chance
        # of the exception being caught down somehow
        self.__failures.append(traceback.format_stack())
        pytest.fail(self.__message)


@pytest.fixture
def block_redis_db(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    from snuba.redis import LazyRedisClient, _redis_clients

    blocked = BlockedObject(
        "attempted to access redis in test that does not use @pytest.mark.redis_db"
    )

    for key in _redis_clients:
        client = _redis_clients[key]
        # A LazyRedisClient forwards calls, so block the client it connects.
        if isinstance(client, LazyRedisClient):
            client = client.get_connected_client()
        monkeypatch.setattr(client, "execute_command", blocked)

    yield

    blocked.snuba_test_teardown()


@pytest.fixture
def block_clickhouse_db(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    from snuba.clusters.cluster import ClickhouseCluster

    blocked = BlockedObject(
        "attempted to access clickhouse in test that does not use @pytest.mark.clickhouse_db"
    )

    monkeypatch.setattr(ClickhouseCluster, "get_query_connection", blocked)
    monkeypatch.setattr(ClickhouseCluster, "get_node_connection", blocked)
    monkeypatch.setattr(ClickhouseCluster, "get_batch_writer", blocked)
    monkeypatch.setattr(ClickhouseCluster, "get_reader", blocked)

    yield

    blocked.snuba_test_teardown()


@pytest.fixture
def redis_db(request: pytest.FixtureRequest) -> Generator[None]:
    if not request.node.get_closest_marker("redis_db"):
        # Make people use the marker explicitly so `-m` works on CLI
        pytest.fail("Need to use redis_db marker if redis_db fixture is used")

    for redis_client in all_redis_clients():
        redis_client.flushdb()

    yield


@pytest.fixture(autouse=True)
def _clear_component_config_option_overrides() -> Generator[None]:
    """Isolate ConfigurableComponent config overrides between tests.

    ConfigurableComponent config is read-only at runtime, sourced from the
    ``configurable_component_overrides`` sentry-option. Tests set overrides in
    that option via ``tests/configs/component_config.py``; those overrides are
    thread-local and persist, so clear the option after every test to stop them
    leaking across tests.
    """
    yield

    from tests.configs.component_config import clear_component_config_overrides

    with contextlib.suppress(Exception):
        clear_component_config_overrides()


def _get_cluster_nodes(cluster: ClickhouseCluster) -> list[ClickhouseNode]:
    """Local and distributed nodes of a cluster, without duplicate hosts.

    The topology does not change during a session, so discover it once per
    cluster. Each discovery runs a system.clusters query, and test_distributed
    lists the same node as both local and distributed.
    """
    nodes = CLUSTER_NODES_CACHE.get(cluster)
    if nodes is None:
        nodes = []
        seen: set[tuple[str, int]] = set()
        for node in [*cluster.get_local_nodes(), *cluster.get_distributed_nodes()]:
            if (node.host_name, node.port) not in seen:
                seen.add((node.host_name, node.port))
                nodes.append(node)
        CLUSTER_NODES_CACHE[cluster] = nodes
    return nodes


def _get_tables(connection: ClickhousePool, database: str) -> set[str]:
    rows = connection.execute(
        "SELECT name FROM system.tables WHERE database = %(database)s",
        {"database": database},
    )
    return {name for (name,) in rows.results}


def _node_has_keeper(connection: ClickhousePool, node: ClickhouseNode) -> bool:
    """Whether the node can read system.zookeeper. It can't without a keeper."""
    key = (node.host_name, node.port)
    if key not in NODE_HAS_KEEPER_CACHE:
        rows = connection.execute(
            "SELECT count() FROM system.tables WHERE database = 'system' AND name = 'zookeeper'"
        )
        NODE_HAS_KEEPER_CACHE[key] = rows.results[0][0] > 0
    return NODE_HAS_KEEPER_CACHE[key]


# Replicated tables that keeper still holds insert-deduplication hashes for.
# 25.8 keeps them under blocks/, 26.x under deduplication_hashes/.
_TABLES_WITH_DEDUP_HASHES = """
    OR name IN (
        SELECT table FROM system.replicas
        WHERE database = %(database)s
        AND zookeeper_path IN (
            SELECT path FROM system.zookeeper
            WHERE path IN (
                SELECT zookeeper_path FROM system.replicas WHERE database = %(database)s
            )
            AND name IN ('blocks', 'deduplication_hashes', 'async_blocks')
            AND numChildren > 0
        )
    )
"""


def _get_dirty_tables(connection: ClickhousePool, database: str, has_keeper: bool) -> set[str]:
    """Tables where TRUNCATE might still change something.

    A table counts as dirty when any of these is true:
    - It isn't a MergeTree. Other engines don't list parts in system.parts.
    - It has an active part. Count parts, not rows: a TTL merge that removes
      every row leaves an active part with no rows.
    - It has a mutation that isn't done.
    - It isn't Replicated and has any system.mutations entry. TRUNCATE drops
      the finished mutations of a plain MergeTree, but not of a Replicated table.
    - It has an entry in system.replication_queue.
    - With a keeper, it is Replicated and keeper still holds insert-dedup
      hashes for it. Those would turn an identical insert in the next test
      into a no-op.

    Inactive parts don't count. TRUNCATE leaves them behind too, and queries
    don't read them.
    """
    rows = connection.execute(
        f"""
        SELECT name FROM system.tables
        WHERE database = %(database)s
        AND (
            NOT endsWith(engine, 'MergeTree')
            OR name IN (
                SELECT table FROM system.parts WHERE database = %(database)s AND active
            )
            OR name IN (
                SELECT table FROM system.mutations WHERE database = %(database)s AND NOT is_done
            )
            OR (
                NOT startsWith(engine, 'Replicated')
                AND name IN (SELECT table FROM system.mutations WHERE database = %(database)s)
            )
            OR name IN (
                SELECT table FROM system.replication_queue WHERE database = %(database)s
            )
            {_TABLES_WITH_DEDUP_HASHES if has_keeper else ""}
        )
        """,
        {"database": database},
    )
    return {name for (name,) in rows.results}


def _build_db_cache(cache_key: CacheKey) -> None:
    """Snapshot current ClickHouse table definitions into DB_MIGRATIONS_CACHE[cache_key].
    Call immediately after Runner().run_all(...) to capture exactly the applied migrations."""
    node_table_cache: NodeTableCache = {}
    for storage_key in get_all_storage_keys():
        storage = get_storage(storage_key)
        cluster = storage.get_cluster()
        database = cluster.get_database()
        for node in _get_cluster_nodes(cluster):
            if (cluster, node) in node_table_cache:
                continue
            connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
            rows = connection.execute(
                f"SELECT name, create_table_query FROM system.tables WHERE database='{database}'"
            )
            mv_tables = []
            non_mv_tables = []
            for table_name, create_table_query in rows.results:
                if "MATERIALIZED VIEW" in create_table_query:
                    mv_tables.append((table_name, create_table_query))
                else:
                    non_mv_tables.append((table_name, create_table_query))
            # non-MVs must be created before the materialized views that depend on them
            for table_name, create_table_query in non_mv_tables + mv_tables:
                node_table_cache.setdefault((cluster, node), {})[table_name] = create_table_query
    DB_MIGRATIONS_CACHE[cache_key] = node_table_cache


def _apply_db_cache(cache_key: CacheKey) -> None:
    """Re-create cached tables that are missing, such as after a test dropped them.

    Like CREATE ... IF NOT EXISTS, this leaves existing tables alone, but it
    checks for them with one system.tables query per node instead of one DDL
    statement per table.
    """
    for (cluster, node), tables in DB_MIGRATIONS_CACHE[cache_key].items():
        connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
        existing = _get_tables(connection, cluster.get_database())
        for table_name, create_table_query in tables.items():
            if table_name in existing:
                continue
            idempotent_query = create_table_query.replace(
                "CREATE TABLE", "CREATE TABLE IF NOT EXISTS"
            ).replace(
                "CREATE MATERIALIZED VIEW",
                "CREATE MATERIALIZED VIEW IF NOT EXISTS",
            )
            connection.execute(idempotent_query)


def _run_db_fixture(
    request: pytest.FixtureRequest,
    marker_name: str,
    groups: Sequence[MigrationGroup] | None,
    cache_key: CacheKey,
) -> Generator[None]:
    """Shared body for clickhouse table creation fixtures.

    Args:
        request:     pytest FixtureRequest, used for marker validation.
        marker_name: The pytest marker name (e.g. "clickhouse_db").
        groups:      MigrationGroup(s) to run, or None to run all migrations.
        cache_key:   Key into DB_MIGRATIONS_CACHE. None means all migrations.
                     Pass a frozenset of MigrationGroup values for group-scoped fixtures.
                     Pass None to skip caching entirely.
    """
    from snuba.migrations.runner import Runner

    if not request.node.get_closest_marker(marker_name):
        pytest.fail(f"Need to use {marker_name} marker if {marker_name} fixture is used")

    try:
        reset_dataset_factory()
        if cache_key is not None and cache_key in DB_MIGRATIONS_CACHE:
            _apply_db_cache(cache_key)
        else:
            runner = Runner()
            if groups is None:
                runner.run_all(force=True)
            else:
                for group in groups:
                    runner.run_all(group=group, force=True)
            if cache_key is not None:
                _build_db_cache(cache_key)
        yield
    finally:
        _clear_db()


def _clear_db() -> None:
    tables_by_node: dict[tuple[ClickhouseCluster, ClickhouseNode], set[str]] = {}
    for storage_key in get_all_storage_keys():
        storage = get_storage(storage_key)
        cluster = storage.get_cluster()

        schema = storage.get_schema()
        if (
            isinstance(schema, WritableTableSchema)
            or storage_key == StorageKey.EAP_ITEMS_DOWNSAMPLE_8
            or storage_key == StorageKey.EAP_ITEMS_DOWNSAMPLE_64
            or storage_key == StorageKey.EAP_ITEMS_DOWNSAMPLE_512
            or storage_key == StorageKey.OUTCOMES_HOURLY
            or storage_key == StorageKey.OUTCOMES_DAILY
        ):
            assert isinstance(schema, TableSchema)
            table_name = schema.get_local_table_name()
            for node in _get_cluster_nodes(cluster):
                tables_by_node.setdefault((cluster, node), set()).add(table_name)

    for (cluster, node), table_names in tables_by_node.items():
        connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
        database = cluster.get_database()
        dirty_tables = _get_dirty_tables(connection, database, _node_has_keeper(connection, node))
        for table_name in sorted(table_names & dirty_tables):
            connection.execute(f"TRUNCATE TABLE IF EXISTS {database}.{table_name}")


def _drop_tables() -> None:
    # Discover every node before dropping anything. Multi-cluster configs share
    # one physical DB name; the first DROP would break get_local_nodes() on the
    # next cluster if discovery still attached that database.
    planned: list[tuple[str, str, str, bool, str | None, bool | None, ClickhouseNode]] = []
    seen_nodes: set[tuple[str, str, int]] = set()
    for cluster_cfg in settings.CLUSTERS:
        database_name = cluster_cfg["database"]
        user = cluster_cfg.get("user", "default")
        password = cluster_cfg.get("password", "")
        secure = cluster_cfg.get("secure", False)
        ca_certs = cluster_cfg.get("ca_certs")
        verify = cluster_cfg.get("verify")
        for node in _bootstrap_cluster_nodes(cluster_cfg):
            key = (database_name, node.host_name, node.port)
            if key in seen_nodes:
                continue
            seen_nodes.add(key)
            planned.append((database_name, user, password, secure, ca_certs, verify, node))

    for database_name, user, password, secure, ca_certs, verify, node in planned:
        connection = build_pool(
            ClickhouseClientSettings.MIGRATE,
            node,
            user,
            password,
            None,
            secure,
            ca_certs,
            verify,
        )
        connection.command(f"DROP DATABASE IF EXISTS {database_name};")
        connection.command(f"CREATE DATABASE {database_name};")
        # On ClickHouse 26.8, ALTERs that run a mutation get slower the longer
        # one Keeper session lives through tables being dropped and recreated.
        # A fresh session is fast again, so give each test that rebuilds the
        # tables its own. Reconnecting drops the session under every query on
        # the server, so skip it when other pytest-xdist workers share it.
        if "PYTEST_XDIST_WORKER" not in os.environ and _node_has_keeper(connection, node):
            connection.command("SYSTEM RECONNECT ZOOKEEPER")


@pytest.fixture
def custom_clickhouse_db(
    request: pytest.FixtureRequest,
    # _restore_tables() connects to the worker's database before _drop_tables()
    # could create it, so a worker whose first test uses this fixture needs it.
    create_databases: None,
) -> Generator[None]:
    if not request.node.get_closest_marker("custom_clickhouse_db"):
        # Make people use the marker explicitly so `-m` works on CLI
        pytest.fail(
            "Need to use custom_clickhouse_db marker if custom_clickhouse_db fixture is used"
        )
    with _restore_tables():
        try:
            _drop_tables()
            yield
        finally:
            _drop_tables()


@contextlib.contextmanager
def _restore_tables() -> Generator[None]:
    """Put back the tables, and the migration status rows, that a test drops.

    The next DB fixture would recreate the tables from DB_MIGRATIONS_CACHE, but
    not the status rows, and without them every migration looks pending.
    """
    from snuba.migrations.runner import LOCAL_TABLE_NAME

    # Table name to CREATE query, tables before the materialized views that
    # read them, by database and node.
    tables: dict[tuple[str, str, int], tuple[ClickhousePool, str, dict[str, str]]] = {}
    for storage_key in get_all_storage_keys():
        cluster = get_storage(storage_key).get_cluster()
        database = cluster.get_database()
        for node in _get_cluster_nodes(cluster):
            key = (database, node.host_name, node.port)
            if key not in tables:
                connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
                rows = connection.execute(
                    """
                    SELECT name, create_table_query
                    FROM system.tables
                    WHERE database = %(database)s
                    ORDER BY engine = 'MaterializedView'
                    """,
                    {"database": database},
                )
                tables[key] = (connection, database, dict(rows.results))

    cluster = get_cluster(StorageSetKey.MIGRATIONS)
    status = f"{cluster.get_database()}.{LOCAL_TABLE_NAME}"
    kept = f"{cluster.get_database()}_kept.{LOCAL_TABLE_NAME}"
    kept_on = []
    for node in cluster.get_local_nodes():
        connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
        if connection.execute(f"EXISTS TABLE {status}").results[0][0]:
            connection.execute(f"CREATE DATABASE IF NOT EXISTS {cluster.get_database()}_kept")
            connection.execute(
                f"CREATE OR REPLACE TABLE {kept} ENGINE = Memory AS SELECT * FROM {status}"
            )
            kept_on.append(connection)
    try:
        yield
    finally:
        for connection, database, queries in tables.values():
            existing = _get_tables(connection, database)
            for name, query in queries.items():
                if name not in existing:
                    connection.execute(query)
        for connection in kept_on:
            connection.execute(
                f"INSERT INTO {status} SELECT * FROM {kept} WHERE (SELECT count() FROM {status}) = 0",
                settings={"insert_deduplicate": 0},
            )


@pytest.fixture
def clickhouse_db(request: pytest.FixtureRequest, create_databases: None) -> Generator[None]:
    yield from _run_db_fixture(
        request=request,
        marker_name="clickhouse_db",
        groups=None,
        cache_key=frozenset(),
    )


@pytest.fixture
def events_db(request: pytest.FixtureRequest, create_databases: None) -> Generator[None]:
    groups = [
        MigrationGroup.EVENTS,
        MigrationGroup.TRANSACTIONS,
        MigrationGroup.DISCOVER,
        MigrationGroup.GROUP_ATTRIBUTES,
        MigrationGroup.SEARCH_ISSUES,
    ]
    yield from _run_db_fixture(
        request=request,
        marker_name="events_db",
        groups=groups,
        cache_key=frozenset(groups),
    )


@pytest.fixture
def eap(request: pytest.FixtureRequest, create_databases: None) -> Generator[None]:
    groups = [MigrationGroup.EVENTS_ANALYTICS_PLATFORM, MigrationGroup.OUTCOMES]
    yield from _run_db_fixture(
        request=request,
        marker_name="eap",
        groups=groups,
        cache_key=frozenset(groups),
    )


@pytest.fixture(autouse=True)
def clear_recorded_metrics() -> Generator[None]:
    from snuba.utils.metrics.backends.testing import clear_recorded_metric_calls

    yield

    clear_recorded_metric_calls()


@pytest.fixture
def convert_legacy_to_snql() -> Callable[[str, str], str]:
    def convert(data: str, entity: str) -> str:
        legacy = json.loads(data)
        sdk_output = json_to_snql(legacy, entity)
        return json.dumps(sdk_output.to_dict())

    return convert


@pytest.fixture
def _build_snql_post_methods(
    request: Any,
    test_entity: str | tuple[str, str],
    test_app: Any,
    convert_legacy_to_snql: Callable[[str, str], str],
) -> Callable[..., Any]:
    dataset = entity = ""
    if isinstance(test_entity, tuple):
        entity, dataset = test_entity
    else:
        dataset = entity = test_entity

    endpoint = f"/{dataset}/snql"

    def simple_post(data: str, entity: str = entity, referrer: str = "test") -> Any:
        data = convert_legacy_to_snql(data, entity)
        return test_app.post(endpoint, data=data, headers={"referer": referrer})

    return simple_post
