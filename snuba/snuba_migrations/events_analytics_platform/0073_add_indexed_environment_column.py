from collections.abc import Sequence

from snuba.clickhouse.columns import Column, String
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations
from snuba.migrations.columns import MigrationModifiers as Modifiers
from snuba.migrations.operations import OperationTarget, SqlOperation

storage_set = StorageSetKey.EVENTS_ANALYTICS_PLATFORM
ro_storage_set = StorageSetKey.EVENTS_ANALYTICS_PLATFORM_RO

column = Column("indexed_environment", String(Modifiers(codecs=["ZSTD(1)"])))
after = "indexed_name"

TABLE_PREFIXES = [
    f"{generation}{tier}"
    for generation in ("eap_items_1", "eap_items_2")
    for tier in ("", "_downsample_8", "_downsample_64", "_downsample_512")
]
TABLES: list[tuple[str, OperationTarget, StorageSetKey]] = (
    [(f"{p}_local", OperationTarget.LOCAL, storage_set) for p in TABLE_PREFIXES]
    + [(f"{p}_dist", OperationTarget.DISTRIBUTED, storage_set) for p in TABLE_PREFIXES]
    + [(f"{p}_dist_ro", OperationTarget.DISTRIBUTED, ro_storage_set) for p in TABLE_PREFIXES]
)


class Migration(migration.ClickhouseNodeMigration):
    blocking = False

    def forwards_ops(self) -> Sequence[SqlOperation]:
        return [
            operations.AddColumn(
                storage_set=table_storage_set,
                table_name=table_name,
                column=column,
                after=after,
                target=target,
            )
            for table_name, target, table_storage_set in TABLES
        ]

    def backwards_ops(self) -> Sequence[SqlOperation]:
        return [
            operations.DropColumn(
                storage_set=table_storage_set,
                table_name=table_name,
                column_name=column.name,
                target=target,
            )
            for table_name, target, table_storage_set in reversed(TABLES)
        ]
