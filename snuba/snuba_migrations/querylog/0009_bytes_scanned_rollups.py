from collections.abc import Sequence
from dataclasses import dataclass

from snuba.clickhouse.columns import Column, DateTime, String, UInt
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations, table_engines
from snuba.migrations.columns import MigrationModifiers as Modifiers
from snuba.migrations.operations import OperationTarget


@dataclass(frozen=True)
class Rollup:
    # Prefix of the table and view names, e.g. querylog_bytes_scanned_hourly
    name: str
    # Schedule that follows REFRESH in the view definition
    refresh: str
    partition_by: str
    # Rows expire this long after the start of their bucket
    ttl: str

    @property
    def local_table(self) -> str:
        return f"{self.name}_local"

    @property
    def dist_table(self) -> str:
        return f"{self.name}_dist"

    @property
    def view(self) -> str:
        return f"{self.name}_mv"


HOURLY = Rollup(
    name="querylog_bytes_scanned_hourly",
    refresh="EVERY 1 HOUR OFFSET 10 MINUTE",
    partition_by="toMonday(timestamp)",
    ttl="timestamp + toIntervalDay(90)",
)

# The daily rollup is built from the hourly table, not from querylog.
# DEPENDS ON makes each daily refresh wait for the hourly view's refresh.
DAILY = Rollup(
    name="querylog_bytes_scanned_daily",
    refresh=f"EVERY 1 DAY OFFSET 1 HOUR DEPENDS ON {HOURLY.view}",
    partition_by="toStartOfMonth(timestamp)",
    ttl="timestamp + toIntervalMonth(6)",
)

# The sorting key is also the ReplacingMergeTree deduplication key, so it holds
# exactly the time bucket and the group columns. timestamp comes first because
# these tables serve timeseries queries: a time range filter then skips every
# granule outside the range, whatever the query groups or filters by.
ORDER_BY = "(timestamp, dataset, organization, status, referrer)"


def _columns(codecs: Sequence[str] | None) -> Sequence[Column[Modifiers]]:
    return [
        Column("timestamp", DateTime(Modifiers(codecs=codecs))),
        Column("dataset", String(Modifiers(low_cardinality=True, codecs=codecs))),
        Column("referrer", String(Modifiers(low_cardinality=True, codecs=codecs))),
        Column("status", String(Modifiers(low_cardinality=True, codecs=codecs))),
        # querylog.organization is nullable. ClickHouse does not allow nullable
        # columns in a sorting key, so a missing organization is stored as 0.
        Column("organization", UInt(64, Modifiers(codecs=codecs))),
        Column("bytes_scanned", UInt(64, Modifiers(codecs=codecs))),
        Column("query_count", UInt(64, Modifiers(codecs=codecs))),
        Column("refreshed_at", DateTime(Modifiers(codecs=codecs))),
    ]


# The rollup tables compress every column with ZSTD(3). The view's column list
# carries no codecs: it only names the columns it writes to the table.
table_columns = _columns(["ZSTD(3)"])
view_columns = _columns(None)


# Each refresh recomputes the last few complete buckets, not only the newest
# one. Querylog rows arrive through Kafka and can land after their bucket has
# closed, and a refresh can be skipped (for example during a restart). The
# destinations are ReplacingMergeTree tables keyed on the group columns, so the
# row with the latest refreshed_at replaces the earlier ones.
#
# The output column is named timestamp, like the source column. A SELECT alias
# takes priority over a column of the same name in WHERE, so the source column
# is always qualified with its table name.

HOURLY_QUERY = """
SELECT
    toStartOfHour(querylog_local.timestamp) AS timestamp,
    dataset,
    referrer,
    status,
    ifNull(organization, 0) AS organization,
    sum(arraySum(`clickhouse_queries.bytes_scanned`)) AS bytes_scanned,
    count() AS query_count,
    now() AS refreshed_at
FROM querylog_local
WHERE querylog_local.timestamp >= toStartOfHour(now()) - INTERVAL 3 HOUR
  AND querylog_local.timestamp < toStartOfHour(now())
GROUP BY timestamp, dataset, referrer, status, organization
"""

# FINAL collapses the hourly table to one row per group, so each hour is
# counted once even when its earlier copies have not been merged away yet.
DAILY_QUERY = f"""
SELECT
    toStartOfDay({HOURLY.local_table}.timestamp) AS timestamp,
    dataset,
    referrer,
    status,
    organization,
    sum({HOURLY.local_table}.bytes_scanned) AS bytes_scanned,
    sum({HOURLY.local_table}.query_count) AS query_count,
    now() AS refreshed_at
FROM {HOURLY.local_table} FINAL
WHERE {HOURLY.local_table}.timestamp >= toStartOfDay(now()) - INTERVAL 2 DAY
  AND {HOURLY.local_table}.timestamp < toStartOfDay(now())
GROUP BY timestamp, dataset, referrer, status, organization
"""

# The hourly rollup comes first: the daily view reads its table and depends on
# its view.
ROLLUPS = ((HOURLY, HOURLY_QUERY), (DAILY, DAILY_QUERY))


class Migration(migration.ClickhouseNodeMigration):
    """
    Add hourly and daily rollups of bytes scanned from querylog, grouped by
    dataset, referrer, status and organization.

    Each rollup is a refreshable materialized view that writes to a
    ReplacingMergeTree table. Read the tables with FINAL, or with
    argMax(..., refreshed_at), to get one row per group.

    The hourly view reads querylog_local. The daily view reads the hourly
    table and waits for the hourly view through DEPENDS ON.

    The views run on every storage node, so each shard holds the rollup of
    its own querylog rows. The dist tables sum across shards when queried
    with sum(bytes_scanned) ... GROUP BY.
    """

    blocking = False

    def forwards_ops(self) -> Sequence[operations.SqlOperation]:
        ops: list[operations.SqlOperation] = []
        for rollup, query in ROLLUPS:
            ops.extend(
                [
                    operations.CreateTable(
                        storage_set=StorageSetKey.QUERYLOG,
                        table_name=rollup.local_table,
                        columns=table_columns,
                        engine=table_engines.ReplacingMergeTree(
                            storage_set=StorageSetKey.QUERYLOG,
                            order_by=ORDER_BY,
                            version_column="refreshed_at",
                            partition_by=rollup.partition_by,
                            ttl=rollup.ttl,
                        ),
                        target=OperationTarget.LOCAL,
                    ),
                    operations.CreateTable(
                        storage_set=StorageSetKey.QUERYLOG,
                        table_name=rollup.dist_table,
                        columns=table_columns,
                        engine=table_engines.Distributed(
                            local_table_name=rollup.local_table,
                            sharding_key=None,
                        ),
                        target=OperationTarget.DISTRIBUTED,
                    ),
                    operations.CreateMaterializedView(
                        storage_set=StorageSetKey.QUERYLOG,
                        view_name=rollup.view,
                        destination_table_name=rollup.local_table,
                        columns=view_columns,
                        query=query,
                        target=OperationTarget.LOCAL,
                        refresh=rollup.refresh,
                        append=True,
                    ),
                ]
            )
        return ops

    def backwards_ops(self) -> Sequence[operations.SqlOperation]:
        # The views and dist tables are dropped, which stops the refreshes. The
        # local tables and the data in them are kept; their TTLs expire the
        # rows. The CREATE TABLE IF NOT EXISTS in forwards_ops reuses them.
        # The daily view is dropped first because it depends on the hourly view.
        ops: list[operations.SqlOperation] = []
        for rollup, _query in reversed(ROLLUPS):
            ops.extend(
                [
                    operations.DropTable(
                        storage_set=StorageSetKey.QUERYLOG,
                        table_name=rollup.view,
                        target=OperationTarget.LOCAL,
                    ),
                    operations.DropTable(
                        storage_set=StorageSetKey.QUERYLOG,
                        table_name=rollup.dist_table,
                        target=OperationTarget.DISTRIBUTED,
                    ),
                ]
            )
        return ops
