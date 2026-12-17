from collections.abc import Sequence

from snuba.clickhouse.columns import UUID, Column
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations.migration import ClickhouseNodeMigration
from snuba.migrations.operations import AddColumn, DropColumn, OperationTarget

new_columns = (
    ("attribution_id", "litellm_call_id"),
    ("run_group_id", "attribution_id"),
    ("run_id", "run_group_id"),
)
tables = (
    ("llm_proxy_cost_raw_local", OperationTarget.LOCAL),
    ("llm_proxy_cost_raw_dist", OperationTarget.DISTRIBUTED),
)


class Migration(ClickhouseNodeMigration):
    blocking = False

    def forwards_ops(self) -> Sequence[AddColumn]:
        return [
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name=table_name,
                column=Column(name, UUID()),
                after=after,
                target=target,
            )
            for name, after in new_columns
            for table_name, target in tables
        ]

    def backwards_ops(self) -> Sequence[DropColumn]:
        return [op.get_reverse() for op in reversed(self.forwards_ops())]
