import importlib
from unittest.mock import Mock, patch

import pytest

from snuba.datasets.entities.entity_key import EntityKey
from snuba.datasets.entities.factory import get_entity
from snuba.datasets.entities.storage_selectors.eap_items import EAPItemsStorageSelector
from snuba.datasets.session_last_state import (
    TRACE_ITEM_TYPE_USER_SESSION_STATE,
    query_reads_session_last_state,
)
from snuba.datasets.storages.factory import get_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.downsampled_storage_tiers import Tier
from snuba.query.conditions import combine_and_conditions
from snuba.query.data_source.simple import Entity
from snuba.query.dsl import Functions as f
from snuba.query.dsl import column, literal
from snuba.query.expressions import Expression
from snuba.query.logical import Query
from snuba.query.query_settings import HTTPQuerySettings

migration = importlib.import_module(
    "snuba.snuba_migrations.events_analytics_platform.0073_create_eap_session_last_state"
)

EAP_ITEMS_ENTITY = Entity(
    key=EntityKey("eap_items"),
    schema=get_entity(EntityKey("eap_items")).get_data_model(),
    sample=None,
)
CONNECTIONS = get_entity(EntityKey.EAP_ITEMS).get_all_storage_connections()


def _query(*conditions: Expression) -> Query:
    return Query(
        from_clause=EAP_ITEMS_ENTITY,
        condition=combine_and_conditions(list(conditions)) if conditions else None,
    )


def _select(query: Query, tier: Tier = Tier.TIER_1) -> StorageKey:
    settings = HTTPQuerySettings()
    settings.set_sampling_tier(tier)
    return (
        EAPItemsStorageSelector()
        .select_storage(query, settings, CONNECTIONS)
        .storage.get_storage_key()
    )


ORG = f.equals(column("organization_id"), literal(1))
PROJECTS = f.in_(column("project_id"), f.array(literal(1), literal(2)))


@pytest.mark.parametrize("tier", [Tier.TIER_1, Tier.TIER_8, Tier.TIER_512, Tier.TIER_NO_TIER])
def test_last_state_type_selects_the_last_state_storage(tier: Tier) -> None:
    query = _query(ORG, PROJECTS, f.equals(column("item_type"), literal(16)))
    assert query_reads_session_last_state(query)
    assert _select(query, tier) == StorageKey.EAP_SESSION_LAST_STATE


def test_literal_on_either_side() -> None:
    assert query_reads_session_last_state(_query(f.equals(literal(16), column("item_type"))))


@pytest.mark.parametrize(
    "condition",
    [
        f.equals(column("item_type"), literal(12)),
        f.equals(column("item_type"), literal(1)),
        f.or_(
            f.equals(column("item_type"), literal(16)),
            f.equals(column("item_type"), literal(12)),
        ),
        f.equals(column("project_id"), literal(16)),
    ],
)
def test_other_item_types_keep_eap_items(condition: Expression) -> None:
    query = _query(ORG, condition)
    assert not query_reads_session_last_state(query)
    assert _select(query) == StorageKey.EAP_ITEMS


def test_storage_reads_with_final_and_no_prewhere() -> None:
    storage = get_storage(StorageKey.EAP_SESSION_LAST_STATE)
    processors = [type(p).__name__ for p in storage.get_query_processors()]
    assert "ConsistencyEnforcerProcessor" in processors
    # PREWHERE runs before FINAL and would match a superseded update.
    assert "PrewhereProcessor" not in processors
    schema = storage.get_schema()
    assert schema.get_local_table_name() == migration.LOCAL_TABLE  # type: ignore[attr-defined]
    assert schema.get_dist_table_name() == migration.DIST_TABLE  # type: ignore[attr-defined]


def test_view_projection() -> None:
    assert migration.SESSION_LAST_STATE_ITEM_TYPE == TRACE_ITEM_TYPE_USER_SESSION_STATE
    sql = migration.last_state_select()
    # An unqualified item_type in the WHERE would read the replacement and match nothing.
    assert "WHERE src.item_type = 12" in sql
    assert "toUInt8(16) AS item_type" in sql
    assert "toDateTime(toUInt32(src.attributes_float_24['session.started'])) AS timestamp" in sql
    assert "src.attributes_float_34['session.sequence']" in sql
    assert "map('sentry.last_seen'" in sql
    assert "FROM eap_items_1_local AS src" in sql


def test_table_is_keyed_by_session() -> None:
    sql = migration._create_table_sql()
    assert "AS eap_items_1_local" in sql
    assert "ReplacingMergeTree(version)" in sql
    assert "ORDER BY (organization_id, project_id, item_type, timestamp, session_id)" in sql
    assert "PARTITION BY (retention_days, toMonday(timestamp))" in sql


def test_single_node_migration_is_unchanged() -> None:
    local = [op.format_sql() for op in migration.Migration().forwards_ops()]
    assert all("ON CLUSTER" not in sql for sql in local)
    assert "ENGINE ReplacingMergeTree(version)" in local[0]


def _cluster(single_node: bool) -> Mock:
    cluster = Mock()
    cluster.is_single_node.return_value = single_node
    cluster.get_clickhouse_cluster_name.return_value = "storage_cluster"
    cluster.get_clickhouse_distributed_cluster_name.return_value = "query_cluster"
    cluster.get_database.return_value = "default"
    return cluster


def _ops_on_a_cluster() -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    cluster = _cluster(single_node=False)
    with (
        patch.object(migration, "get_cluster", return_value=cluster),
        patch("snuba.migrations.operations.get_cluster", return_value=cluster),
    ):
        m = migration.Migration()
        return (
            [(op.target.value, op.format_sql()) for op in m.forwards_ops()],
            [(op.target.value, op.format_sql()) for op in m.backwards_ops()],
        )


def test_cluster_migration_is_replicated_and_distributed() -> None:
    forwards, backwards = _ops_on_a_cluster()
    local = [sql for target, sql in forwards if target == "local"]
    dist = [sql for target, sql in forwards if target == "distributed"]
    assert all("ON CLUSTER `storage_cluster`" in sql for sql in local)
    assert "ReplicatedReplacingMergeTree(" in local[0]
    assert "/clickhouse/tables/events_analytics_platform/{shard}/default/" in local[0]
    assert local[0].rstrip(";").endswith("SETTINGS index_granularity=8192")
    assert "', '{replica}', version)" in local[0]
    assert any(
        sql.startswith(
            "CREATE MATERIALIZED VIEW IF NOT EXISTS eap_session_last_state_1_mv_1 ON CLUSTER"
        )
        for sql in local
    )
    assert dist[0] == (
        "CREATE TABLE IF NOT EXISTS eap_session_last_state_1_dist ON CLUSTER `query_cluster` "
        "AS eap_items_1_dist ENGINE = Distributed(`storage_cluster`, default, "
        "eap_session_last_state_1_local, cityHash64(reinterpretAsUInt128(trace_id)))"
    )
    assert dist[1] == (
        "ALTER TABLE eap_session_last_state_1_dist ON CLUSTER `query_cluster` "
        "MODIFY COLUMN version UInt128 DEFAULT 0"
    )
    assert [sql.split()[4] for _, sql in backwards] == [
        "eap_session_last_state_1_dist",
        "eap_session_last_state_1_mv_1",
        "eap_session_last_state_1_local",
    ]
    assert all("ON CLUSTER" in sql for _, sql in backwards)
