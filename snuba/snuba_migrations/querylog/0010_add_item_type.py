from collections.abc import Sequence

from snuba.clickhouse.columns import Column, UInt
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations
from snuba.migrations.columns import MigrationModifiers as Modifiers
from snuba.migrations.operations import OperationTarget

COLUMN_NAME = "item_type"
AFTER = "dataset"

# The rollup local tables compress every column with ZSTD(3) (see 0009).
ROLLUP_CODECS = ["ZSTD(3)"]

# The sorting key of the rollup local tables from 0009. It is also their
# ReplacingMergeTree deduplication key, so item_type has to join it: otherwise
# merges would collapse rows that differ only by item_type.
ROLLUP_ORDER_BY = "(timestamp, dataset, organization, status, referrer)"
ROLLUP_ORDER_BY_WITH_ITEM_TYPE = "(timestamp, dataset, organization, status, referrer, item_type)"

# Only the local rollup tables get the column here, not the rollup dist tables.
ROLLUP_LOCAL_TABLES = (
    "querylog_bytes_scanned_hourly_local",
    "querylog_bytes_scanned_daily_local",
)


class Migration(migration.ClickhouseNodeMigration):
    """
    Add item_type, the TraceItemType of an EAP RPC request, to querylog and to
    the local bytes scanned rollup tables.

    item_type is 0 for every request that is not an EAP RPC request (dataset
    eap or storage_routing). For those requests, 0 means the request did not
    specify an item type or it queried more than one item type.

    In the rollup local tables, item_type is appended to the sorting key, which
    is also the deduplication key, so the rollups can be grouped by it.
    """

    blocking = False

    def forwards_ops(self) -> Sequence[operations.SqlOperation]:
        ops: list[operations.SqlOperation] = [
            operations.AddColumn(
                storage_set=StorageSetKey.QUERYLOG,
                table_name="querylog_local",
                column=Column(COLUMN_NAME, UInt(8)),
                after=AFTER,
                target=OperationTarget.LOCAL,
            ),
            operations.AddColumn(
                storage_set=StorageSetKey.QUERYLOG,
                table_name="querylog_dist",
                column=Column(COLUMN_NAME, UInt(8)),
                after=AFTER,
                target=OperationTarget.DISTRIBUTED,
            ),
        ]
        ops += [
            operations.AddSortingKeyColumn(
                storage_set=StorageSetKey.QUERYLOG,
                table_name=table,
                column=Column(COLUMN_NAME, UInt(8, Modifiers(codecs=ROLLUP_CODECS))),
                order_by=ROLLUP_ORDER_BY_WITH_ITEM_TYPE,
                after=AFTER,
                target=OperationTarget.LOCAL,
            )
            for table in ROLLUP_LOCAL_TABLES
        ]
        return ops

    def backwards_ops(self) -> Sequence[operations.SqlOperation]:
        ops: list[operations.SqlOperation] = []
        for table in reversed(ROLLUP_LOCAL_TABLES):
            ops += [
                # A column in the sorting key cannot be dropped, so take it out
                # of the key first.
                operations.ModifyOrderBy(
                    storage_set=StorageSetKey.QUERYLOG,
                    table_name=table,
                    order_by=ROLLUP_ORDER_BY,
                    target=OperationTarget.LOCAL,
                ),
                operations.DropColumn(
                    storage_set=StorageSetKey.QUERYLOG,
                    table_name=table,
                    column_name=COLUMN_NAME,
                    target=OperationTarget.LOCAL,
                ),
            ]
        ops += [
            operations.DropColumn(
                storage_set=StorageSetKey.QUERYLOG,
                table_name="querylog_dist",
                column_name=COLUMN_NAME,
                target=OperationTarget.DISTRIBUTED,
            ),
            operations.DropColumn(
                storage_set=StorageSetKey.QUERYLOG,
                table_name="querylog_local",
                column_name=COLUMN_NAME,
                target=OperationTarget.LOCAL,
            ),
        ]
        return ops
