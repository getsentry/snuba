"""Per-user daily activity from sessions, for Sentry's usage and retention views.

An AggregatingMergeTree keyed by (organization_id, project_id, day, environment, release,
user_id), where `day` is the UTC day the session started, `sessions` a uniqExact state of
session ids and `first_seen` the earliest session start. Both aggregates are idempotent,
so there is one view per eap_items generation (0069) and a backfill
(`INSERT INTO eap_session_user_days_1_local <user_days_select()>`) is safe to rerun.
"""

from collections.abc import Sequence

from snuba.clusters.cluster import get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations, table_engines
from snuba.migrations.columns import MigrationModifiers as Modifiers
from snuba.migrations.operations import OperationTarget, SqlOperation
from snuba.utils.hashes import fnv_1a
from snuba.utils.schemas import (
    UUID,
    AggregateFunction,
    Column,
    DateTime,
    SimpleAggregateFunction,
    String,
    UInt,
)

storage_set = StorageSetKey.EVENTS_ANALYTICS_PLATFORM

LOCAL_TABLE = "eap_session_user_days_1_local"
DIST_TABLE = "eap_session_user_days_1_dist"
VIEWS: list[tuple[str, str]] = [
    ("eap_session_user_days_1_mv_1", "eap_items_1_local"),
    ("eap_session_user_days_1_mv_2", "eap_items_2_local"),
]

USER_SESSION_ITEM_TYPE = 12
NUM_ATTRIBUTE_BUCKETS = 40

columns: list[Column[Modifiers]] = [
    Column("organization_id", UInt(64)),
    Column("project_id", UInt(64)),
    Column("day", DateTime()),
    Column("environment", String()),
    Column("release", String()),
    Column("user_id", String()),
    Column("retention_days", UInt(16)),
    Column("sessions", AggregateFunction("uniqExact", [UUID()])),
    Column("first_seen", SimpleAggregateFunction("min", [DateTime()])),
]

_SRC = "src"


def _bucket(kind: str, name: str) -> str:
    return f"{_SRC}.attributes_{kind}_{fnv_1a(name.encode('utf-8')) % NUM_ATTRIBUTE_BUCKETS}"


def _string(*names: str) -> str:
    """The first of `names` the row has, else ''."""
    expression = "''"
    for name in reversed(names):
        bucket = _bucket("string", name)
        expression = f"if(mapContains({bucket}, '{name}'), {bucket}['{name}'], {expression})"
    return expression


STARTED = f"toDateTime(toUInt32({_bucket('float', 'session.started')}['session.started']))"
USER_ID = _string("user.id", "sentry.user.id")
ENVIRONMENT = _string("sentry.environment", "environment")
RELEASE = _string("sentry.release", "release")

# The rows 0073 keeps, with a user.
SESSION_ROWS_CONDITION = (
    f"{_SRC}.item_type = {USER_SESSION_ITEM_TYPE} "
    f"AND {_SRC}.session_id != toUUID('00000000-0000-0000-0000-000000000000') "
    f"AND mapContains({_bucket('float', 'session.started')}, 'session.started') "
    f"AND mapContains({_bucket('string', 'session.status')}, 'session.status') "
    f"AND {USER_ID} != ''"
)


def user_days_select(source_table: str = "eap_items_1_local") -> str:
    return (
        "SELECT "
        f"{_SRC}.organization_id AS organization_id, "
        f"{_SRC}.project_id AS project_id, "
        f"toStartOfDay({STARTED}) AS day, "
        f"{ENVIRONMENT} AS environment, "
        f"{RELEASE} AS release, "
        f"{USER_ID} AS user_id, "
        f"{_SRC}.retention_days AS retention_days, "
        f"uniqExactState({_SRC}.session_id) AS sessions, "
        f"min({STARTED}) AS first_seen "
        f"FROM {source_table} AS {_SRC} "
        f"WHERE {SESSION_ROWS_CONDITION} "
        "GROUP BY organization_id, project_id, day, environment, release, user_id, retention_days"
    )


def _engine() -> table_engines.AggregatingMergeTree:
    return table_engines.AggregatingMergeTree(
        storage_set=storage_set,
        primary_key="(organization_id, project_id, day)",
        order_by="(organization_id, project_id, day, environment, release, user_id, retention_days)",
        partition_by="(retention_days, toMonday(day))",
        ttl="day + toIntervalDay(retention_days)",
        settings={"index_granularity": "8192"},
    )


class Migration(migration.ClickhouseNodeMigration):
    blocking = False

    def forwards_ops(self) -> Sequence[SqlOperation]:
        ops: list[SqlOperation] = [
            operations.CreateTable(
                storage_set=storage_set,
                table_name=LOCAL_TABLE,
                columns=columns,
                engine=_engine(),
                target=OperationTarget.LOCAL,
            ),
            operations.AddIndex(
                storage_set=storage_set,
                table_name=LOCAL_TABLE,
                index_name="bf_user_id",
                index_expression="user_id",
                index_type="bloom_filter",
                granularity=1,
                target=OperationTarget.LOCAL,
            ),
        ]
        # table_engines.Distributed asserts a multi-node cluster.
        if not get_cluster(storage_set).is_single_node():
            ops.append(
                operations.CreateTable(
                    storage_set=storage_set,
                    table_name=DIST_TABLE,
                    columns=columns,
                    engine=table_engines.Distributed(
                        local_table_name=LOCAL_TABLE, sharding_key=None
                    ),
                    target=OperationTarget.DISTRIBUTED,
                )
            )
        for view, source in VIEWS:
            ops.append(
                operations.CreateMaterializedView(
                    storage_set=storage_set,
                    view_name=view,
                    destination_table_name=LOCAL_TABLE,
                    columns=columns,
                    query=user_days_select(source),
                    target=OperationTarget.LOCAL,
                )
            )
        return ops

    def backwards_ops(self) -> Sequence[SqlOperation]:
        ops: list[SqlOperation] = [
            operations.DropTable(
                storage_set=storage_set, table_name=view, target=OperationTarget.LOCAL
            )
            for view, _ in VIEWS
        ]
        ops.append(
            operations.DropTable(
                storage_set=storage_set, table_name=DIST_TABLE, target=OperationTarget.DISTRIBUTED
            )
        )
        ops.append(
            operations.DropTable(
                storage_set=storage_set, table_name=LOCAL_TABLE, target=OperationTarget.LOCAL
            )
        )
        return ops
