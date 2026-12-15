from collections.abc import Sequence
from dataclasses import dataclass

from snuba.clickhouse.columns import Column, DateTime, String, UInt
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations, table_engines
from snuba.migrations.columns import MigrationModifiers as Modifiers
from snuba.migrations.operations import OperationTarget


@dataclass(frozen=True)
class RollupTable:
    # Prefix of the table name, e.g. querylog_bytes_scanned_hourly
    name: str
    partition_by: str
    # Rows expire this long after the start of their bucket
    ttl: str

    @property
    def local_table(self) -> str:
        return f"{self.name}_local"


HOURLY = RollupTable(
    name="querylog_bytes_scanned_hourly",
    partition_by="toMonday(timestamp)",
    ttl="timestamp + toIntervalDay(90)",
)

DAILY = RollupTable(
    name="querylog_bytes_scanned_daily",
    partition_by="toStartOfMonth(timestamp)",
    ttl="timestamp + toIntervalMonth(6)",
)

ROLLUP_TABLES = (HOURLY, DAILY)

# The sorting key is also the ReplacingMergeTree deduplication key, so it holds
# exactly the time bucket and the group columns. timestamp comes first because
# these tables serve timeseries queries: a time range filter then skips every
# granule outside the range, whatever the query groups or filters by.
ORDER_BY = "(timestamp, dataset, organization, status, referrer)"

# Every column is compressed with ZSTD(3).
CODECS = ["ZSTD(3)"]

columns: Sequence[Column[Modifiers]] = [
    Column("timestamp", DateTime(Modifiers(codecs=CODECS))),
    Column("dataset", String(Modifiers(low_cardinality=True, codecs=CODECS))),
    Column("referrer", String(Modifiers(low_cardinality=True, codecs=CODECS))),
    Column("status", String(Modifiers(low_cardinality=True, codecs=CODECS))),
    # querylog.organization is nullable. ClickHouse does not allow nullable
    # columns in a sorting key, so a missing organization is stored as 0.
    Column("organization", UInt(64, Modifiers(codecs=CODECS))),
    Column("bytes_scanned", UInt(64, Modifiers(codecs=CODECS))),
    Column("query_count", UInt(64, Modifiers(codecs=CODECS))),
    Column("refreshed_at", DateTime(Modifiers(codecs=CODECS))),
]


class Migration(migration.ClickhouseNodeMigration):
    """
    Add the local tables for the hourly and daily rollups of bytes scanned
    from querylog, grouped by dataset, referrer, status and organization.

    The tables are ReplacingMergeTree tables versioned by refreshed_at, so a
    rollup window that is written more than once is counted once. Read them
    with FINAL, or with argMax(..., refreshed_at), to get one row per group.

    A later migration adds the dist tables and the refreshable materialized
    views that fill these tables.
    """

    blocking = False

    def forwards_ops(self) -> Sequence[operations.SqlOperation]:
        return [
            operations.CreateTable(
                storage_set=StorageSetKey.QUERYLOG,
                table_name=table.local_table,
                columns=columns,
                engine=table_engines.ReplacingMergeTree(
                    storage_set=StorageSetKey.QUERYLOG,
                    order_by=ORDER_BY,
                    version_column="refreshed_at",
                    partition_by=table.partition_by,
                    ttl=table.ttl,
                ),
                target=OperationTarget.LOCAL,
            )
            for table in ROLLUP_TABLES
        ]

    def backwards_ops(self) -> Sequence[operations.SqlOperation]:
        return [
            operations.DropTable(
                storage_set=StorageSetKey.QUERYLOG,
                table_name=table.local_table,
                target=OperationTarget.LOCAL,
            )
            for table in reversed(ROLLUP_TABLES)
        ]
