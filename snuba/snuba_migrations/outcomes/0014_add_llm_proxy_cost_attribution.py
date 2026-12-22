from collections.abc import Sequence

from snuba.clickhouse.columns import UUID, Column
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations.migration import ClickhouseNodeMigration
from snuba.migrations.operations import (
    AddColumn,
    DropColumn,
    OperationTarget,
    SqlOperation,
)


class Migration(ClickhouseNodeMigration):
    blocking = False

    def forwards_ops(self) -> Sequence[SqlOperation]:
        return [
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_local",
                column=Column("attribution_id", UUID()),
                after="litellm_call_id",
                target=OperationTarget.LOCAL,
            ),
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_local",
                column=Column("run_group_id", UUID()),
                after="attribution_id",
                target=OperationTarget.LOCAL,
            ),
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_local",
                column=Column("run_id", UUID()),
                after="run_group_id",
                target=OperationTarget.LOCAL,
            ),
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_dist",
                column=Column("attribution_id", UUID()),
                after="litellm_call_id",
                target=OperationTarget.DISTRIBUTED,
            ),
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_dist",
                column=Column("run_group_id", UUID()),
                after="attribution_id",
                target=OperationTarget.DISTRIBUTED,
            ),
            AddColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_dist",
                column=Column("run_id", UUID()),
                after="run_group_id",
                target=OperationTarget.DISTRIBUTED,
            ),
        ]

    def backwards_ops(self) -> Sequence[SqlOperation]:
        return [
            DropColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_dist",
                column_name="run_id",
                target=OperationTarget.DISTRIBUTED,
            ),
            DropColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_dist",
                column_name="run_group_id",
                target=OperationTarget.DISTRIBUTED,
            ),
            DropColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_dist",
                column_name="attribution_id",
                target=OperationTarget.DISTRIBUTED,
            ),
            DropColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_local",
                column_name="run_id",
                target=OperationTarget.LOCAL,
            ),
            DropColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_local",
                column_name="run_group_id",
                target=OperationTarget.LOCAL,
            ),
            DropColumn(
                storage_set=StorageSetKey.OUTCOMES,
                table_name="llm_proxy_cost_raw_local",
                column_name="attribution_id",
                target=OperationTarget.LOCAL,
            ),
        ]
