"""Regression tests for the ClickHouse DB fixtures in tests/conftest.py.

_clear_db truncates only the tables that _get_dirty_tables reports. These
tests check that every table a test can leave state in still ends up empty,
with no insert-dedup state that would swallow an identical insert in the next
test.
"""

from collections.abc import Sequence
from typing import Any
from unittest.mock import patch

import pytest

from snuba.clickhouse.pool import ClickhousePool
from snuba.clusters.cluster import ClickhouseClientSettings, ClickhouseCluster, ClickhouseNode
from snuba.datasets.storages.factory import get_storage, get_writable_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.migrations.groups import MigrationGroup
from tests.conftest import (
    DB_MIGRATIONS_CACHE,
    _apply_db_cache,
    _clear_db,
    _drop_tables,
    _get_cluster_nodes,
    _get_dirty_tables,
    _node_has_keeper,
    _restore_tables,
)

# A single-row block with fixed values, so inserting it twice sends the same
# block both times. Replicated tables would deduplicate the second insert if
# the first one's hash were still in keeper.
BLOCK_X = (
    "INSERT INTO {table} (project_id, timestamp, event_id, retention_days, deleted) "
    "VALUES (1, '2100-01-05 00:00:00', '00000000000000000000000000000001', 90, 0)"
)
# The row's TTL (timestamp + retention_days) passed long ago.
EXPIRED_ROW = (
    "INSERT INTO {table} (project_id, timestamp, event_id, retention_days, deleted) "
    "VALUES (1, '2000-01-05 00:00:00', '00000000000000000000000000000002', 90, 0)"
)
# Groups of the events_db fixture, which these tests use.
EVENTS_DB_CACHE_KEY = frozenset(
    [
        MigrationGroup.EVENTS,
        MigrationGroup.TRANSACTIONS,
        MigrationGroup.DISCOVER,
        MigrationGroup.GROUP_ATTRIBUTES,
        MigrationGroup.SEARCH_ISSUES,
    ]
)


def _errors() -> tuple[ClickhouseNode, ClickhousePool, str, str]:
    storage = get_writable_storage(StorageKey.ERRORS)
    cluster = storage.get_cluster()
    node = _get_cluster_nodes(cluster)[0]
    connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
    table = storage.get_table_writer().get_schema().get_local_table_name()
    return node, connection, cluster.get_database(), table


def _scalar(connection: ClickhousePool, query: str) -> Any:
    return connection.execute(query).results[0][0]


def _row_count(connection: ClickhousePool, database: str, table: str) -> int:
    return int(_scalar(connection, f"SELECT count() FROM {database}.{table}"))


def _active_parts(connection: ClickhousePool, database: str, table: str) -> int:
    return int(
        _scalar(
            connection,
            "SELECT count() FROM system.parts "
            f"WHERE database = '{database}' AND table = '{table}' AND active",
        )
    )


def _mutations(connection: ClickhousePool, database: str, table: str) -> int:
    return int(
        _scalar(
            connection,
            f"SELECT count() FROM system.mutations WHERE database = '{database}' AND table = '{table}'",
        )
    )


def _is_dirty(connection: ClickhousePool, node: ClickhouseNode, database: str, table: str) -> bool:
    return table in _get_dirty_tables(connection, database, _node_has_keeper(connection, node))


def _truncated_tables(connection: ClickhousePool) -> list[str]:
    """Run _clear_db and return the tables it truncated, in order."""
    execute = type(connection).execute
    with patch.object(type(connection), "execute", autospec=True, side_effect=execute) as spy:
        _clear_db()
    return [
        call.args[1].split(".")[-1]
        for call in spy.call_args_list
        if call.args[1].startswith("TRUNCATE TABLE")
    ]


def _assert_identical_insert_is_kept(connection: ClickhousePool, database: str, table: str) -> None:
    """Insert block X into an empty table and check that it wasn't deduplicated."""
    assert _row_count(connection, database, table) == 0
    connection.execute(BLOCK_X.format(table=f"{database}.{table}"))
    assert _row_count(connection, database, table) == 1


@pytest.mark.events_db
def test_untouched_table_is_not_truncated() -> None:
    node, connection, database, table = _errors()
    # Migrations can leave finished mutations, such as a MODIFY COLUMN, on a
    # fresh table. The first clear drops them.
    _clear_db()
    assert not _is_dirty(connection, node, database, table)
    assert table not in _truncated_tables(connection)


@pytest.mark.events_db
def test_table_with_data_is_truncated() -> None:
    node, connection, database, table = _errors()
    connection.execute(BLOCK_X.format(table=f"{database}.{table}"))
    assert _is_dirty(connection, node, database, table)

    truncated = _truncated_tables(connection)

    assert table in truncated
    assert truncated == sorted(truncated)
    assert _row_count(connection, database, table) == 0
    assert _active_parts(connection, database, table) == 0
    assert not _is_dirty(connection, node, database, table)
    _assert_identical_insert_is_kept(connection, database, table)


@pytest.mark.events_db
def test_zero_row_part_after_ttl_merge_is_truncated() -> None:
    node, connection, database, table = _errors()
    connection.execute(EXPIRED_ROW.format(table=f"{database}.{table}"))
    connection.execute(f"OPTIMIZE TABLE {database}.{table} FINAL")
    assert _row_count(connection, database, table) == 0
    if _active_parts(connection, database, table) == 0:
        pytest.skip("ClickHouse already removed the empty part")
    assert _is_dirty(connection, node, database, table)

    assert table in _truncated_tables(connection)
    assert _active_parts(connection, database, table) == 0


@pytest.mark.events_db
@pytest.mark.parametrize(
    "empty_table",
    [
        pytest.param(
            "ALTER TABLE {table} DELETE WHERE 1 SETTINGS mutations_sync = 2",
            id="alter_delete",
        ),
        pytest.param(
            "DELETE FROM {table} WHERE 1 SETTINGS mutations_sync = 2",
            id="lightweight_delete",
        ),
        pytest.param("ALTER TABLE {table} DROP PARTITION ID '{partition}'", id="drop_partition"),
        pytest.param(
            "ALTER TABLE {table} DETACH PARTITION ID '{partition}'", id="detach_partition"
        ),
        pytest.param("TRUNCATE TABLE {table}", id="test_truncates"),
    ],
)
def test_table_emptied_by_the_test_is_left_clean(empty_table: str) -> None:
    node, connection, database, table = _errors()
    connection.execute(BLOCK_X.format(table=f"{database}.{table}"))
    partition = _scalar(
        connection,
        "SELECT partition_id FROM system.parts "
        f"WHERE database = '{database}' AND table = '{table}' AND active",
    )
    connection.execute(empty_table.format(table=f"{database}.{table}", partition=partition))
    assert _row_count(connection, database, table) == 0

    _clear_db()

    assert _active_parts(connection, database, table) == 0
    assert not _is_dirty(connection, node, database, table)
    engine = _scalar(
        connection,
        f"SELECT engine FROM system.tables WHERE database = '{database}' AND name = '{table}'",
    )
    if not engine.startswith("Replicated"):
        # TRUNCATE drops the finished mutations of a plain MergeTree.
        assert _mutations(connection, database, table) == 0
    _assert_identical_insert_is_kept(connection, database, table)


# The next two tests run in this order and share block X across a real fixture
# teardown. Under test_distributed the table is Replicated, so the second test
# loses its insert if the first test's dedup hash survived _clear_db.


@pytest.mark.events_db
def test_identical_insert_across_fixtures_first() -> None:
    _, connection, database, table = _errors()
    _assert_identical_insert_is_kept(connection, database, table)


@pytest.mark.events_db
def test_identical_insert_across_fixtures_second() -> None:
    _, connection, database, table = _errors()
    _assert_identical_insert_is_kept(connection, database, table)


def _schemas(connection: ClickhousePool, database: str) -> dict[str, str]:
    rows = connection.execute(
        "SELECT name, create_table_query FROM system.tables WHERE database = %(database)s",
        {"database": database},
    )
    return dict(rows.results)


def _assert_cached_schemas(nodes: Sequence[tuple[ClickhouseCluster, ClickhouseNode]]) -> None:
    for cluster, node in nodes:
        connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
        expected = DB_MIGRATIONS_CACHE[EVENTS_DB_CACHE_KEY][(cluster, node)]
        actual = _schemas(connection, cluster.get_database())
        assert {name: actual.get(name) for name in expected} == expected


@pytest.mark.events_db
def test_apply_db_cache_restores_dropped_tables() -> None:
    nodes = list(DB_MIGRATIONS_CACHE[EVENTS_DB_CACHE_KEY])
    with _restore_tables():
        _drop_tables()

        _apply_db_cache(EVENTS_DB_CACHE_KEY)

        _assert_cached_schemas(nodes)


# custom_clickhouse_db drops every database. The events_db test after it must
# still get the cached schema back.


@pytest.mark.custom_clickhouse_db
def test_custom_clickhouse_db_drops_tables() -> None:
    cluster = get_storage(StorageKey.ERRORS).get_cluster()
    node = _get_cluster_nodes(cluster)[0]
    connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
    database = cluster.get_database()
    assert not _schemas(connection, database)


@pytest.mark.events_db
def test_events_db_after_custom_clickhouse_db_has_cached_schema() -> None:
    _assert_cached_schemas(list(DB_MIGRATIONS_CACHE[EVENTS_DB_CACHE_KEY]))
    _, connection, database, table = _errors()
    _assert_identical_insert_is_kept(connection, database, table)
