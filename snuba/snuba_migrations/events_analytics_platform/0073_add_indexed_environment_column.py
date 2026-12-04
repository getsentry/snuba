from collections.abc import Callable, Sequence

from snuba.clickhouse.columns import Column, String, UInt
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations import migration, operations
from snuba.migrations.columns import MigrationModifiers as Modifiers
from snuba.migrations.operations import OperationTarget, SqlOperation
from snuba.snuba_migrations.events_analytics_platform.templates import (
    downsample_mv_select,
    get_eap_items_columns,
    swap_downsample_materialized_views,
)
from snuba.utils.schemas import UUID, Array, Bool, Float, Int, Map

storage_set = StorageSetKey.EVENTS_ANALYTICS_PLATFORM
ro_storage_set = StorageSetKey.EVENTS_ANALYTICS_PLATFORM_RO

_codec = Modifiers(codecs=["ZSTD(1)"])

column_name = "indexed_environment"
after = "indexed_name"
new_column: Column[Modifiers] = Column(column_name, String(_codec))

index_name = f"bf_{column_name}"
index_expression = column_name
index_type = "bloom_filter"
index_granularity = 1

GENERATIONS = ("eap_items_1", "eap_items_2")
TIERS = ("", "_downsample_8", "_downsample_64", "_downsample_512")
TABLE_PREFIXES: list[str] = [f"{gen}{tier}" for gen in GENERATIONS for tier in TIERS]

TABLES: list[tuple[str, OperationTarget, StorageSetKey]] = (
    [(f"{p}_local", OperationTarget.LOCAL, storage_set) for p in TABLE_PREFIXES]
    + [(f"{p}_dist", OperationTarget.DISTRIBUTED, storage_set) for p in TABLE_PREFIXES]
    + [(f"{p}_dist_ro", OperationTarget.DISTRIBUTED, ro_storage_set) for p in TABLE_PREFIXES]
)
LOCAL_TABLES: list[str] = [f"{p}_local" for p in TABLE_PREFIXES]

V1_MV = ("eap_items_1_local", "eap_items_1_downsample", 10, 11)
V2_MV = ("eap_items_2_local", "eap_items_2_downsample", 1, 2)


array_attribute_columns: list[Column[Modifiers]] = [
    Column("attributes_array_string", Map(String(), Array(String()), modifiers=_codec)),
    Column("attributes_array_int", Map(String(), Array(Int(64)), modifiers=_codec)),
    Column("attributes_array_float", Map(String(), Array(Float(64)), modifiers=_codec)),
    Column("attributes_array_bool", Map(String(), Array(Bool()), modifiers=_codec)),
]
session_id: Column[Modifiers] = Column("session_id", UUID())
ai_conversation_id: Column[Modifiers] = Column("ai_conversation_id", String(modifiers=_codec))
version_column: Column[Modifiers] = Column("version", UInt(64, modifiers=_codec))


def _old_mv_columns() -> list[Column[Modifiers]]:
    columns = get_eap_items_columns()
    columns.extend(array_attribute_columns)
    at = next(i for i, c in enumerate(columns) if c.name == "trace_id") + 1
    return columns[:at] + [session_id, ai_conversation_id] + columns[at:] + [version_column]


def _new_mv_columns() -> list[Column[Modifiers]]:
    columns = _old_mv_columns()
    at = next(i for i, c in enumerate(columns) if c.name == after) + 1
    return columns[:at] + [new_column] + columns[at:]


def _query_for_weight(columns: list[Column[Modifiers]], source_table: str) -> Callable[[int], str]:
    def inner(sampling_weight: int) -> str:
        return downsample_mv_select(
            columns,
            sampling_weight,
            where_predicate=f"cityHash64(item_id) % {sampling_weight}",
            source_table=source_table,
        )

    return inner


def _swap_views(forwards: bool) -> list[SqlOperation]:
    columns = _new_mv_columns() if forwards else _old_mv_columns()
    ops: list[SqlOperation] = []
    for source_table, table_prefix, old_version, new_version in (V1_MV, V2_MV):
        ops.extend(
            swap_downsample_materialized_views(
                columns=columns,
                create_version=new_version if forwards else old_version,
                drop_version=old_version if forwards else new_version,
                query_for_weight=_query_for_weight(columns, source_table),
                table_prefix=table_prefix,
            )
        )
    return ops


class Migration(migration.ClickhouseNodeMigration):
    blocking = False

    def forwards_ops(self) -> Sequence[SqlOperation]:
        ops: list[SqlOperation] = [
            operations.AddColumn(
                storage_set=table_storage_set,
                table_name=table_name,
                column=new_column,
                after=after,
                target=target,
            )
            for table_name, target, table_storage_set in TABLES
        ]
        ops.extend(
            operations.AddIndex(
                storage_set=storage_set,
                table_name=table_name,
                index_name=index_name,
                index_expression=index_expression,
                index_type=index_type,
                granularity=index_granularity,
                target=OperationTarget.LOCAL,
            )
            for table_name in LOCAL_TABLES
        )
        ops.extend(_swap_views(forwards=True))
        return ops

    def backwards_ops(self) -> Sequence[SqlOperation]:
        ops: list[SqlOperation] = _swap_views(forwards=False)
        ops.extend(
            operations.DropIndex(
                storage_set=storage_set,
                table_name=table_name,
                index_name=index_name,
                target=OperationTarget.LOCAL,
            )
            for table_name in LOCAL_TABLES
        )
        ops.extend(
            operations.DropColumn(
                storage_set=table_storage_set,
                table_name=table_name,
                column_name=column_name,
                target=target,
            )
            for table_name, target, table_storage_set in reversed(TABLES)
        )
        return ops
