import importlib
from unittest.mock import Mock, patch

from snuba.datasets.entities.entity_key import EntityKey
from snuba.datasets.entities.factory import get_entity
from snuba.datasets.factory import get_dataset
from snuba.datasets.storages.factory import get_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.query.snql.parser import parse_snql_query

migration = importlib.import_module(
    "snuba.snuba_migrations.events_analytics_platform.0074_create_eap_session_user_days"
)


def test_projection_counts_session_updates_with_a_user() -> None:
    sql = migration.user_days_select()
    assert "FROM eap_items_1_local AS src" in sql
    assert "src.item_type = 12" in sql
    assert "mapContains(src.attributes_float_24, 'session.started')" in sql
    assert "mapContains(src.attributes_string_13, 'session.status')" in sql
    assert ") != ''" in sql
    assert (
        "toStartOfDay(toDateTime(toUInt32(src.attributes_float_24['session.started']))) AS day"
        in sql
    )
    assert "uniqExactState(src.session_id) AS sessions" in sql
    assert (
        "min(toDateTime(toUInt32(src.attributes_float_24['session.started']))) AS first_seen" in sql
    )


def test_projection_reads_the_coalesced_attribute_names() -> None:
    sql = migration.user_days_select()
    assert (
        "if(mapContains(src.attributes_string_1, 'user.id'), src.attributes_string_1['user.id'], "
        "if(mapContains(src.attributes_string_14, 'sentry.user.id'), "
        "src.attributes_string_14['sentry.user.id'], '')) AS user_id"
    ) in sql
    assert "'sentry.environment'" in sql and "src.attributes_string_34['environment']" in sql
    assert "'sentry.release'" in sql and "src.attributes_string_30['release']" in sql


def test_one_view_per_eap_items_generation() -> None:
    ops = [op.format_sql() for op in migration.Migration().forwards_ops()]
    views = [sql for sql in ops if sql.startswith("CREATE MATERIALIZED VIEW")]
    assert len(views) == 2
    assert "FROM eap_items_1_local AS src" in views[0]
    assert "FROM eap_items_2_local AS src" in views[1]
    assert all("TO eap_session_user_days_1_local" in sql for sql in views)


def test_single_node_table() -> None:
    ops = [(op.target.value, op.format_sql()) for op in migration.Migration().forwards_ops()]
    assert all(target == "local" for target, _ in ops)
    create = ops[0][1]
    assert "ON CLUSTER" not in create
    assert "ENGINE AggregatingMergeTree()" in create
    assert "sessions AggregateFunction(uniqExact, UUID)" in create
    assert "first_seen SimpleAggregateFunction(min, DateTime)" in create
    assert (
        "ORDER BY (organization_id, project_id, day, environment, release, user_id, retention_days)"
        in create
    )
    assert "PARTITION BY (retention_days, toMonday(day))" in create
    assert "TTL day + toIntervalDay(retention_days)" in create


def test_cluster_table_is_replicated_and_distributed() -> None:
    cluster = Mock()
    cluster.is_single_node.return_value = False
    cluster.get_clickhouse_cluster_name.return_value = "storage_cluster"
    cluster.get_clickhouse_distributed_cluster_name.return_value = "query_cluster"
    cluster.get_database.return_value = "default"
    with (
        patch.object(migration, "get_cluster", return_value=cluster),
        patch("snuba.migrations.operations.get_cluster", return_value=cluster),
        patch("snuba.migrations.table_engines.settings.CLICKHOUSE_ZOOKEEPER_OVERRIDE", {}),
    ):
        m = migration.Migration()
        forwards = [(op.target.value, op.format_sql()) for op in m.forwards_ops()]
        backwards = [(op.target.value, op.format_sql()) for op in m.backwards_ops()]
        engine = migration._engine().get_sql(cluster, migration.LOCAL_TABLE)
    assert engine.startswith(
        "ReplicatedAggregatingMergeTree('/clickhouse/tables/events_analytics_platform/{shard}/"
        "default/eap_session_user_days_1_local', '{replica}')"
    )
    local = [sql for target, sql in forwards if target == "local"]
    dist = [sql for target, sql in forwards if target == "distributed"]
    assert all("ON CLUSTER 'storage_cluster'" in sql for sql in local)
    assert len(dist) == 1
    assert "eap_session_user_days_1_dist ON CLUSTER 'query_cluster'" in dist[0]
    assert "Distributed(`storage_cluster`, default, eap_session_user_days_1_local)" in dist[0]
    assert [sql.split()[4] for _, sql in backwards] == [
        "eap_session_user_days_1_mv_1",
        "eap_session_user_days_1_mv_2",
        "eap_session_user_days_1_dist",
        "eap_session_user_days_1_local",
    ]


def test_storage_and_entity() -> None:
    storage = get_storage(StorageKey("eap_session_user_days"))
    schema = storage.get_schema()
    assert schema.get_local_table_name() == migration.LOCAL_TABLE  # type: ignore[attr-defined]
    assert schema.get_dist_table_name() == migration.DIST_TABLE  # type: ignore[attr-defined]
    entity = get_entity(EntityKey("eap_session_user_days"))
    assert entity.required_time_column == "day"
    columns = {c.name for c in entity.get_data_model().columns}
    assert {c.name for c in migration.columns} == columns
    assert entity in get_dataset("events_analytics_platform").get_all_entities()


USAGE_QUERY = """
MATCH {
    MATCH {
        MATCH (eap_session_user_days)
        SELECT user_id, day, toUnixTimestamp(toStartOfDay(min(first_seen))) AS first
        BY user_id, day
        WHERE organization_id = 1
        AND project_id IN array(1, 2)
        AND day >= toDateTime('2026-11-25T00:00:00')
        AND day < toDateTime('2026-12-23T00:00:00')
        AND release IN array('4.10.0')
    }
    SELECT user_id, min(first) AS first_day, arraySort(groupArray(day)) AS active_days
    BY user_id
}
SELECT first_day, active_days, count() AS users
BY first_day, active_days
ORDER BY first_day ASC, active_days ASC
LIMIT 10000
"""


def test_usage_query_parses_against_the_entity() -> None:
    query = parse_snql_query(USAGE_QUERY, get_dataset("events_analytics_platform"))
    inner = query.get_from_clause().get_from_clause()  # type: ignore[union-attr]
    assert inner.get_from_clause().key == EntityKey("eap_session_user_days")  # type: ignore[union-attr]
    assert {s.name for s in query.get_selected_columns()} == {"first_day", "active_days", "users"}
