"""The newest update of every user session, one row per session.

Session updates (item_type 12) are copied by a view into a ReplacingMergeTree created
`AS eap_items_1_local`, stored as item_type 16. `timestamp` is rewritten to the session's
start, so all its updates share one sort key and partition and replace each other.
`version` packs `session.sequence << 64 | update time << 32 | low 32 bits of item_id`;
the update time is kept in the `sentry.last_seen` attribute. Reads use FINAL.

eap_items is sharded by trace_id, which Relay sets to the session id, so a session's
updates all land on one shard.

No backfill: run `INSERT INTO eap_session_last_state_1_local <last_state_select()>` once
by hand if needed; it is idempotent.
"""

from collections.abc import Sequence

from snuba.clusters.cluster import get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations, table_engines
from snuba.migrations.operations import OperationTarget, SqlOperation
from snuba.utils.hashes import fnv_1a

storage_set = StorageSetKey.EVENTS_ANALYTICS_PLATFORM

SOURCE_TABLE = "eap_items_1_local"
LOCAL_TABLE = "eap_session_last_state_1_local"
VIEW = "eap_session_last_state_1_mv_1"
# Query nodes host no local table, so the dist table is templated off eap_items' (see 0069).
SOURCE_DIST_TABLE = "eap_items_1_dist"
DIST_TABLE = "eap_session_last_state_1_dist"
SHARDING_KEY = "cityHash64(reinterpretAsUInt128(trace_id))"
VERSION_TYPE = "UInt128"

USER_SESSION_ITEM_TYPE = 12
SESSION_LAST_STATE_ITEM_TYPE = 16

NUM_ATTRIBUTE_BUCKETS = 40

# Source columns are qualified: in `SELECT * REPLACE (x AS item_type)` an unqualified
# `item_type`, even in WHERE, resolves to the replacement.
_SRC = "src"


def _float_bucket(name: str) -> str:
    return f"attributes_float_{fnv_1a(name.encode('utf-8')) % NUM_ATTRIBUTE_BUCKETS}"


def _string_bucket(name: str) -> str:
    return f"attributes_string_{fnv_1a(name.encode('utf-8')) % NUM_ATTRIBUTE_BUCKETS}"


def _float_attribute(name: str) -> str:
    return f"{_SRC}.{_float_bucket(name)}['{name}']"


STARTED = _float_attribute("session.started")
SEQUENCE = _float_attribute("session.sequence")
LAST_SEEN_BUCKET = _float_bucket("sentry.last_seen")

# Session updates only: release-health bucket rows have no session id or start, and rows
# Sentry writes about a session (classifier verdicts) have no status and must not become
# its last state.
SESSION_ROWS_CONDITION = (
    f"{_SRC}.item_type = {USER_SESSION_ITEM_TYPE} "
    f"AND {_SRC}.session_id != toUUID('00000000-0000-0000-0000-000000000000') "
    f"AND mapContains({_SRC}.{_float_bucket('session.started')}, 'session.started') "
    f"AND mapContains({_SRC}.{_string_bucket('session.status')}, 'session.status')"
)


def last_state_select(source_table: str = SOURCE_TABLE) -> str:
    """The view's projection; also used by hand for a backfill."""
    updated_at = f"toUnixTimestamp({_SRC}.timestamp)"
    return (
        "SELECT * REPLACE ("
        f"toUInt8({SESSION_LAST_STATE_ITEM_TYPE}) AS item_type, "
        f"toDateTime(toUInt32({STARTED})) AS timestamp, "
        f"mapUpdate({_SRC}.{LAST_SEEN_BUCKET}, "
        f"map('sentry.last_seen', toFloat64({updated_at}))) AS {LAST_SEEN_BUCKET}, "
        f"bitShiftLeft(toUInt128(toUInt64({SEQUENCE})), 64) "
        f"+ bitShiftLeft(toUInt128({updated_at}), 32) "
        f"+ toUInt128(bitAnd({_SRC}.item_id, 0xFFFFFFFF)) AS version"
        f") FROM {source_table} AS {_SRC} WHERE {SESSION_ROWS_CONDITION}"
    )


def _on_cluster_clause(distributed: bool) -> str:
    cluster = get_cluster(storage_set)
    if cluster.is_single_node():
        return ""
    name = (
        cluster.get_clickhouse_distributed_cluster_name()
        if distributed
        else cluster.get_clickhouse_cluster_name()
    )
    return f" ON CLUSTER `{name}`" if name else ""


def _create_table_sql() -> str:
    engine = table_engines.ReplacingMergeTree(
        storage_set=storage_set,
        version_column="version",
        primary_key="(organization_id, project_id, item_type, timestamp)",
        order_by="(organization_id, project_id, item_type, timestamp, session_id)",
        partition_by="(retention_days, toMonday(timestamp))",
        ttl="timestamp + toIntervalDay(retention_days)",
        settings={"index_granularity": "8192"},
    ).get_sql(get_cluster(storage_set), LOCAL_TABLE)
    return (
        f"CREATE TABLE IF NOT EXISTS {LOCAL_TABLE}{_on_cluster_clause(distributed=False)} "
        f"AS {SOURCE_TABLE} ENGINE {engine}"
    )


def _modify_version_sql(table: str, distributed: bool) -> str:
    return (
        f"ALTER TABLE {table}{_on_cluster_clause(distributed)} "
        f"MODIFY COLUMN version {VERSION_TYPE} DEFAULT 0"
    )


def _create_dist_table_sql() -> str:
    # Not table_engines.Distributed, which asserts a multi-node cluster (as in 0069).
    cluster = get_cluster(storage_set)
    return (
        f"CREATE TABLE IF NOT EXISTS {DIST_TABLE}{_on_cluster_clause(distributed=True)} "
        f"AS {SOURCE_DIST_TABLE} ENGINE = Distributed(`{cluster.get_clickhouse_cluster_name()}`, "
        f"{cluster.get_database()}, {LOCAL_TABLE}, {SHARDING_KEY})"
    )


class Migration(migration.ClickhouseNodeMigration):
    blocking = False

    def forwards_ops(self) -> Sequence[SqlOperation]:
        return [
            operations.RunSql(
                storage_set=storage_set,
                statement=_create_table_sql(),
                target=OperationTarget.LOCAL,
            ),
            # UInt128 to fit sequence, time and item_id; the widest parse_schema.py reads.
            operations.RunSql(
                storage_set=storage_set,
                statement=_modify_version_sql(LOCAL_TABLE, distributed=False),
                target=OperationTarget.LOCAL,
            ),
            operations.RunSql(
                storage_set=storage_set,
                statement=(
                    f"ALTER TABLE {LOCAL_TABLE}{_on_cluster_clause(distributed=False)} "
                    "ADD INDEX IF NOT EXISTS mm_last_seen "
                    f"{LAST_SEEN_BUCKET}['sentry.last_seen'] TYPE minmax GRANULARITY 1"
                ),
                target=OperationTarget.LOCAL,
            ),
            operations.RunSql(
                storage_set=storage_set,
                statement=(
                    f"CREATE MATERIALIZED VIEW IF NOT EXISTS {VIEW}"
                    f"{_on_cluster_clause(distributed=False)} TO {LOCAL_TABLE} "
                    f"AS {last_state_select()}"
                ),
                target=OperationTarget.LOCAL,
            ),
            operations.RunSql(
                storage_set=storage_set,
                statement=_create_dist_table_sql(),
                target=OperationTarget.DISTRIBUTED,
            ),
            operations.RunSql(
                storage_set=storage_set,
                statement=_modify_version_sql(DIST_TABLE, distributed=True),
                target=OperationTarget.DISTRIBUTED,
            ),
        ]

    def backwards_ops(self) -> Sequence[SqlOperation]:
        return [
            operations.DropTable(
                storage_set=storage_set, table_name=DIST_TABLE, target=OperationTarget.DISTRIBUTED
            ),
            operations.DropTable(
                storage_set=storage_set, table_name=VIEW, target=OperationTarget.LOCAL
            ),
            operations.DropTable(
                storage_set=storage_set, table_name=LOCAL_TABLE, target=OperationTarget.LOCAL
            ),
        ]
