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

    @property
    def local_table(self) -> str:
        return f"{self.name}_local"

    @property
    def dist_table(self) -> str:
        return f"{self.name}_dist"

    @property
    def view(self) -> str:
        return f"{self.name}_mv"


# Querylog rows arrive through Kafka up to about 20 minutes after their
# timestamp. A bucket is only written once it is older than this, so every row
# that belongs to it has landed.
LATENESS = "INTERVAL 30 MINUTE"

# The hourly refresh runs once LATENESS has passed for the hour that just ended.
HOURLY = Rollup(
    name="querylog_bytes_scanned_hourly",
    refresh="EVERY 1 HOUR OFFSET 30 MINUTE",
)

# The daily rollup is built from the hourly table, not from querylog.
# DEPENDS ON makes each daily refresh wait for the hourly view's refresh.
DAILY = Rollup(
    name="querylog_bytes_scanned_daily",
    refresh=f"EVERY 1 DAY OFFSET 1 HOUR DEPENDS ON {HOURLY.view}",
)


def _columns(codecs: Sequence[str] | None) -> Sequence[Column[Modifiers]]:
    return [
        Column("timestamp", DateTime(Modifiers(codecs=codecs))),
        Column("dataset", String(Modifiers(low_cardinality=True, codecs=codecs))),
        Column("item_type", UInt(8, Modifiers(codecs=codecs))),
        Column("referrer", String(Modifiers(low_cardinality=True, codecs=codecs))),
        Column("status", String(Modifiers(low_cardinality=True, codecs=codecs))),
        Column("organization", UInt(64, Modifiers(codecs=codecs))),
        Column("bytes_scanned", UInt(64, Modifiers(codecs=codecs))),
        Column("query_count", UInt(64, Modifiers(codecs=codecs))),
        Column("refreshed_at", DateTime(Modifiers(codecs=codecs))),
    ]


# The dist tables match the local tables from 0009, with item_type from 0010.
# Those compress every column with ZSTD(3). The view's column list carries no
# codecs: it only names the columns it writes to the local table.
dist_table_columns = _columns(["ZSTD(3)"])
view_columns = _columns(None)


# Each refresh writes the complete buckets that are not in its destination
# table yet, and nothing else. The window starts one bucket after the newest
# bucket in the destination (the watermark) and ends at the last bucket that is
# complete. A normal refresh writes exactly one bucket. A bucket is never
# written twice, so rows are not rewritten. A refresh that runs after skipped
# ones (for example after a restart) writes the missed buckets once, up to the
# limit below for the hourly view.
#
# Rows that land more than LATENESS after their bucket closes are not counted.
#
# The destinations are still ReplacingMergeTree tables versioned by
# refreshed_at, so a bucket that is written again (by a manual backfill, or by
# another replica running the same refresh) is counted once when read with
# FINAL.
#
# The output column is named timestamp, like the source column. A SELECT alias
# takes priority over a column of the same name in WHERE, so the source column
# is always qualified with its table name, and the watermark subqueries alias
# their table.

# A refresh never goes back more than 2 hours, so it reads at most 2 hours of
# querylog: on the first refresh, when the hourly table is empty (max() then
# returns 1970-01-01), and after skipped refreshes. Hours more than 2 hours old
# that were missed during an outage are not written.
HOURLY_QUERY = f"""
SELECT
    toStartOfHour(querylog_local.timestamp) AS timestamp,
    dataset,
    item_type,
    referrer,
    status,
    ifNull(organization, 0) AS organization,
    sum(arraySum(`clickhouse_queries.bytes_scanned`)) AS bytes_scanned,
    count() AS query_count,
    now() AS refreshed_at
FROM querylog_local
WHERE querylog_local.timestamp >= (
        SELECT greatest(
            max(watermark.timestamp) + INTERVAL 1 HOUR,
            toStartOfHour(now()) - INTERVAL 2 HOUR
        )
        FROM {HOURLY.local_table} AS watermark
    )
  AND querylog_local.timestamp < toStartOfHour(now() - {LATENESS})
GROUP BY timestamp, dataset, item_type, referrer, status, organization
"""

# A day is written once the hourly table holds its last hour, so the window
# ends at the start of the day of the newest hourly bucket plus one hour. If
# the hourly view falls behind, the daily view waits for it instead of summing
# a partial day.
#
# The first day after a deploy is partial and is never rewritten. For example,
# deployed at 14:10 on Dec 18 (the hourly view goes back at most 2 hours):
#
#   Dec 18  00:00 ......... 12:00 ##################### 24:00   partial
#                           ^ first hourly bucket
#   Dec 19  00:00 ############################################## 24:00   full
#
#   Dec 19 01:00 daily refresh writes Dec 18 = sum(12:00..23:00)
#   Dec 20 01:00 daily refresh writes Dec 19 = sum(00:00..23:00)
#
# FINAL collapses the hourly table to one row per group, in case an hour was
# written more than once.
DAILY_QUERY = f"""
SELECT
    toStartOfDay({HOURLY.local_table}.timestamp) AS timestamp,
    dataset,
    item_type,
    referrer,
    status,
    organization,
    sum({HOURLY.local_table}.bytes_scanned) AS bytes_scanned,
    sum({HOURLY.local_table}.query_count) AS query_count,
    now() AS refreshed_at
FROM {HOURLY.local_table} FINAL
WHERE {HOURLY.local_table}.timestamp >= (
        SELECT max(watermark.timestamp) + INTERVAL 1 DAY
        FROM {DAILY.local_table} AS watermark
    )
  AND {HOURLY.local_table}.timestamp < (
        SELECT toStartOfDay(max(hourly.timestamp) + INTERVAL 1 HOUR)
        FROM {HOURLY.local_table} AS hourly
    )
GROUP BY timestamp, dataset, item_type, referrer, status, organization
"""

# The hourly rollup comes first: the daily view reads its table and depends on
# its view.
ROLLUPS = ((HOURLY, HOURLY_QUERY), (DAILY, DAILY_QUERY))


class Migration(migration.ClickhouseNodeMigration):
    """
    Add the dist tables and the refreshable materialized views for the hourly
    and daily rollups of bytes scanned from querylog, grouped by dataset,
    item_type, referrer, status and organization. The local tables they write
    to were added in 0009, and item_type in 0010.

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
                        table_name=rollup.dist_table,
                        columns=dist_table_columns,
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
        # Dropping the views stops the refreshes. The local tables and their
        # data belong to 0009 and are kept.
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
