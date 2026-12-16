from __future__ import annotations

import pytest

from snuba.clusters.cluster import ClickhouseClientSettings, get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations.groups import MigrationGroup, get_group_loader
from snuba.migrations.runner import MigrationKey, Runner

MIGRATION = MigrationKey(MigrationGroup.QUERYLOG, "0010_add_item_type")

ROLLUP_LOCAL_TABLES = (
    "querylog_bytes_scanned_hourly_local",
    "querylog_bytes_scanned_daily_local",
)
TABLES = (
    "querylog_local",
    "querylog_dist",
    *ROLLUP_LOCAL_TABLES,
)

ROLLUP_SORTING_KEY = "timestamp, dataset, organization, status, referrer"


def _item_type_tables() -> set[str]:
    cluster = get_cluster(StorageSetKey.QUERYLOG)
    connection = cluster.get_query_connection(ClickhouseClientSettings.MIGRATE)
    rows = connection.execute(
        "SELECT table FROM system.columns "
        f"WHERE database = '{cluster.get_database()}' AND name = 'item_type' "
        f"AND table IN {TABLES!r}"
    ).results
    return {table for (table,) in rows}


def _sorting_keys() -> dict[str, str]:
    cluster = get_cluster(StorageSetKey.QUERYLOG)
    connection = cluster.get_query_connection(ClickhouseClientSettings.MIGRATE)
    rows = connection.execute(
        "SELECT name, sorting_key FROM system.tables "
        f"WHERE database = '{cluster.get_database()}' AND name IN {ROLLUP_LOCAL_TABLES!r}"
    ).results
    return dict(rows)


@pytest.mark.custom_clickhouse_db
def test_item_type_migration_forwards_and_backwards() -> None:
    if not get_cluster(StorageSetKey.QUERYLOG).is_single_node():
        return

    runner = Runner()
    runner.run_migration(MigrationKey(MigrationGroup.SYSTEM, "0001_migrations"), force=True)
    # Stop at this migration: a later one can depend on item_type, and the
    # runner only reverses the newest applied migration.
    for migration_id in get_group_loader(MigrationGroup.QUERYLOG).get_migrations():
        runner.run_migration(MigrationKey(MigrationGroup.QUERYLOG, migration_id), force=True)
        if migration_id == MIGRATION.migration_id:
            break

    # A single node cluster has no dist tables.
    assert _item_type_tables() == {"querylog_local", *ROLLUP_LOCAL_TABLES}
    assert _sorting_keys() == dict.fromkeys(ROLLUP_LOCAL_TABLES, f"{ROLLUP_SORTING_KEY}, item_type")

    runner.reverse_migration(MIGRATION, force=True)
    assert _item_type_tables() == set()
    assert _sorting_keys() == dict.fromkeys(ROLLUP_LOCAL_TABLES, ROLLUP_SORTING_KEY)

    runner.run_migration(MIGRATION, force=True)
    assert _item_type_tables() == {"querylog_local", *ROLLUP_LOCAL_TABLES}
    assert _sorting_keys() == dict.fromkeys(ROLLUP_LOCAL_TABLES, f"{ROLLUP_SORTING_KEY}, item_type")
