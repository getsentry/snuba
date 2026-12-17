from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from snuba.clusters.cluster import ClickhouseClientSettings, get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations.groups import MigrationGroup, get_group_loader
from snuba.migrations.runner import MigrationKey, Runner

MIGRATION = MigrationKey(MigrationGroup.OUTCOMES, "0014_add_llm_proxy_cost_attribution")
LOCAL_TABLE = "llm_proxy_cost_raw_local"
DIST_TABLE = "llm_proxy_cost_raw_dist"
UNKNOWN = UUID(int=0)


@pytest.mark.custom_clickhouse_db
def test_llm_proxy_cost_attribution_migration() -> None:
    runner = Runner()
    runner.run_migration(MigrationKey(MigrationGroup.SYSTEM, "0001_migrations"), force=True)
    for migration_id in get_group_loader(MigrationGroup.OUTCOMES).get_migrations():
        if migration_id == MIGRATION.migration_id:
            break
        runner.run_migration(MigrationKey(MigrationGroup.OUTCOMES, migration_id), force=True)

    cluster = get_cluster(StorageSetKey.OUTCOMES)
    connection = cluster.get_query_connection(ClickhouseClientSettings.MIGRATE)
    tables = [LOCAL_TABLE] if cluster.is_single_node() else [LOCAL_TABLE, DIST_TABLE]
    read_table = LOCAL_TABLE if cluster.is_single_node() else DIST_TABLE

    def columns(table: str) -> list[tuple[str, str]]:
        return list(
            connection.execute(
                "SELECT name, type FROM system.columns "
                "WHERE database = currentDatabase() AND table = %(table)s ORDER BY position",
                {"table": table},
            ).results
        )

    def insert(call_id: str, cost: float, **ids: UUID) -> None:
        row = {
            "timestamp": datetime.now(UTC),
            "org_id": 1,
            "litellm_call_id": call_id,
            "total_cost_usd": cost,
            **ids,
        }
        connection.insert(LOCAL_TABLE, [row])

    original = columns(LOCAL_TABLE)
    upgraded = original + [
        ("attribution_id", "UUID"),
        ("run_group_id", "UUID"),
        ("run_id", "UUID"),
    ]
    insert("before", 0.25)

    runner.run_migration(MIGRATION, force=True)
    for table in tables:
        assert columns(table) == upgraded

    attribution, group, run, partial_run = uuid4(), uuid4(), uuid4(), uuid4()
    insert("legacy", 0.5)
    insert("partial", 0.125, run_id=partial_run)
    insert("full", 1.0, attribution_id=attribution, run_group_id=group, run_id=run)

    select_costs = "SELECT litellm_call_id, total_cost_usd"
    from_table = f"FROM {read_table} WHERE org_id = 1 ORDER BY litellm_call_id"
    select_ids = f"{select_costs}, attribution_id, run_group_id, run_id {from_table}"
    expected = [
        ("before", 0.25, UNKNOWN, UNKNOWN, UNKNOWN),
        ("full", 1, attribution, group, run),
        ("legacy", 0.5, UNKNOWN, UNKNOWN, UNKNOWN),
        ("partial", 0.125, UNKNOWN, UNKNOWN, partial_run),
    ]
    assert connection.execute(select_ids).results == expected

    runner.reverse_migration(MIGRATION, force=True)
    for table in tables:
        assert columns(table) == original
    costs = [(call, cost) for call, cost, *_ in expected]
    assert connection.execute(f"{select_costs} {from_table}").results == costs

    runner.run_migration(MIGRATION, force=True)
    for table in tables:
        assert columns(table) == upgraded
    assert connection.execute(select_ids).results == [
        (call, cost, UNKNOWN, UNKNOWN, UNKNOWN) for call, cost in costs
    ]
