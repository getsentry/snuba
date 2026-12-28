from __future__ import annotations

import logging
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

import structlog

from snuba import settings
from snuba.clickhouse.columns import Column
from snuba.clickhouse.pool import ClickhousePool

# this import needs to be exactly like this in order to facilitate use of
# importlib.reload in tests
from snuba.clusters import cluster
from snuba.clusters.cluster import ClickhouseClientSettings, ClickhouseNode, get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from snuba.migrations.columns import MigrationModifiers
from snuba.migrations.table_engines import TableEngine

logger = structlog.get_logger().bind(module=__name__)


class OperationMissingNodes(Exception):
    pass


class OperationTarget(Enum):
    """
    Represents the target nodes of an operation.
    Either local, distributed.
    """

    LOCAL = "local"
    DISTRIBUTED = "distributed"
    UNSET = "unset"  # target is not set. will throw an error if executed

    def __repr__(self) -> str:
        return f"OperationTarget.{self.value.upper()}"


class SqlOperation(ABC):
    def __init__(
        self,
        storage_set: StorageSetKey,
        target: OperationTarget,
        settings: Mapping[str, Any] | None = None,
    ):
        self._storage_set = storage_set
        self._settings = settings
        self.target = target

    @property
    def storage_set(self) -> StorageSetKey:
        return self._storage_set

    def _get_on_cluster_clause(self) -> str:
        """Returns ON CLUSTER clause for multi-node clusters, empty string otherwise.

        Uses the appropriate cluster name based on target type:
        - LOCAL: uses cluster_name (for storage nodes)
        - DISTRIBUTED: uses distributed_cluster_name (for query nodes)
        """
        cluster = get_cluster(self._storage_set)
        if cluster.is_single_node():
            return ""

        # Use the appropriate cluster name based on target type
        if self.target == OperationTarget.DISTRIBUTED:
            cluster_name = cluster.get_clickhouse_distributed_cluster_name()
        else:
            cluster_name = cluster.get_clickhouse_cluster_name()

        if cluster_name:
            return f" ON CLUSTER '{cluster_name}'"
        return ""

    def _get_execution_node(self) -> ClickhouseNode | None:
        """Returns a single node to execute DDL on (ON CLUSTER handles distribution)."""
        cluster = get_cluster(self._storage_set)
        if self.target == OperationTarget.DISTRIBUTED:
            if cluster.is_single_node():
                return None
            nodes = cluster.get_distributed_nodes()
            return nodes[0] if nodes else None
        if self.target == OperationTarget.LOCAL:
            nodes = cluster.get_local_nodes()
            return nodes[0] if nodes else None
        raise ValueError(f"Target not set for {self}")

    def get_nodes(self) -> Sequence[ClickhouseNode]:
        """
        This should return the given local or dist nodes for which the operation should
        be ran. If there are no nodes found, this probably means something is wrong.

        However, this will return `[]` in the event that the target typs is for the
        distributed nodes and the cluster is a single node cluster, since there are
        no dist nodes in a single node cluster.
        """
        if self.target not in [OperationTarget.LOCAL, OperationTarget.DISTRIBUTED]:
            raise ValueError(f"Target not set for {self}")

        cluster = get_cluster(self._storage_set)

        nodes = (
            cluster.get_local_nodes()
            if self.target == OperationTarget.LOCAL
            else cluster.get_distributed_nodes()
        )

        if nodes or (
            not nodes and self.target == OperationTarget.DISTRIBUTED and cluster.is_single_node()
        ):
            return nodes

        raise OperationMissingNodes(
            f"No {self.target.value} nodes found for {cluster.get_clickhouse_cluster_name()}"
        )

    def execute(self) -> None:
        """Execute DDL using ON CLUSTER (single-node execution, cluster handles distribution)."""
        cluster = get_cluster(self._storage_set)
        node = self._get_execution_node()
        if node is None:
            return  # Valid for distributed on single-node

        connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
        sql = self.format_sql()
        if settings.LOG_MIGRATIONS:
            logger.info(f"Executing op: {sql}")
            logger.info(f"Executing on {self.target.value} node: {node}")
        try:
            connection.command(sql, settings=self._settings)
            # No polling needed - alter_sync=2 and mutations_sync=2 ensure ClickHouse
            # blocks until all replicas confirm completion
        except Exception:
            logger.exception(
                f"Failed to execute operation on {self.storage_set}, target: {self.target}\n{sql}\n{self._settings}"
            )
            raise

    def _execute_per_node(self) -> None:
        """Execute SQL on each node individually (for operations that don't support ON CLUSTER)."""
        nodes = self.get_nodes()
        cluster = get_cluster(self._storage_set)
        sql = self.format_sql()
        if nodes and settings.LOG_MIGRATIONS:
            logger.info(f"Executing op: {sql}")
        for node in nodes:
            connection = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
            if settings.LOG_MIGRATIONS:
                logger.info(f"Executing on {self.target.value} node: {node}")
            try:
                connection.command(sql, settings=self._settings)
            except Exception:
                logger.exception(
                    f"Failed to execute operation on {self.storage_set}, target: {self.target}\n{sql}\n{self._settings}"
                )
                raise

    @abstractmethod
    def format_sql(self) -> str:
        raise NotImplementedError

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, SqlOperation):
            return False
        return other.format_sql() == self.format_sql()


class RunSql(SqlOperation):
    """
    Runs arbitrary SQL statements.

    If the SQL contains ON CLUSTER, it executes on a single node (letting
    ClickHouse handle distribution). Otherwise, it uses per-node execution
    since the SQL may not support ON CLUSTER syntax (e.g., queries, DML).
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        statement: str,
        target: OperationTarget = OperationTarget.UNSET,
    ) -> None:
        super().__init__(storage_set, target=target)
        self.__statement = statement

    def execute(self) -> None:
        if "ON CLUSTER" in self.__statement.upper():
            # SQL already has ON CLUSTER, use single-node execution
            super().execute()
        else:
            # No ON CLUSTER, execute on each node individually
            self._execute_per_node()

    def format_sql(self) -> str:
        return self.__statement


class RetryOnSyncError:
    def execute(self) -> None:
        for i in range(30, -1, -1):  # wait at most ~30 seconds
            try:
                super().execute()  # type: ignore[misc]
                break
            except Exception as e:
                # Metadata on replica is not up to date with common metadata in Zookeeper (status code = 517)
                if i and e.code == 517:  # type: ignore[attr-defined]
                    time.sleep(1)
                else:
                    raise


class CreateTable(SqlOperation):
    """
    The create table operation takes a table name, column list and table engine.
    All other clauses (e.g. ORDER BY, PARTITION BY, SETTINGS) are parameters to
    engine as they are specific to the ClickHouse table engine selected.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        columns: Sequence[Column[MigrationModifiers]],
        engine: TableEngine,
        target: OperationTarget = OperationTarget.UNSET,
        settings: Mapping[str, Any] | None = None,
    ):
        super().__init__(storage_set, target=target, settings=settings)
        self.table_name = table_name
        self.__columns = columns
        self.engine = engine

    def format_sql(self) -> str:
        columns = ", ".join([col.for_schema() for col in self.__columns])
        cluster = get_cluster(self._storage_set)
        engine = self.engine.get_sql(cluster, self.table_name)
        on_cluster = self._get_on_cluster_clause()
        return (
            f"CREATE TABLE IF NOT EXISTS {self.table_name}{on_cluster} ({columns}) ENGINE {engine};"
        )


class CreateMaterializedView(SqlOperation):
    def __init__(
        self,
        storage_set: StorageSetKey,
        view_name: str,
        destination_table_name: str,
        columns: Sequence[Column[MigrationModifiers]],
        query: str,
        target: OperationTarget = OperationTarget.UNSET,
        refresh: str | None = None,
        append: bool = False,
    ) -> None:
        """
        ``refresh`` makes this a refreshable materialized view. It is the
        schedule that follows the REFRESH keyword, e.g.
        ``"EVERY 1 HOUR OFFSET 10 MINUTE"``. A refreshable view runs ``query``
        on that schedule instead of on every insert into the source table.
        By default each refresh replaces the destination table's contents.
        With ``append=True`` each refresh inserts its rows into the
        destination table instead.
        """
        if append and refresh is None:
            raise ValueError("append is only valid for refreshable materialized views")
        self.__view_name = view_name
        self.__destination_table_name = destination_table_name
        self.__columns = columns
        self.__query = query
        self.__refresh = refresh
        self.__append = append
        super().__init__(storage_set, target=target)

    def format_sql(self) -> str:
        columns = ", ".join([col.for_schema() for col in self.__columns])
        on_cluster = self._get_on_cluster_clause()
        refresh = f" REFRESH {self.__refresh}" if self.__refresh is not None else ""
        append = " APPEND" if self.__append else ""
        return f"CREATE MATERIALIZED VIEW IF NOT EXISTS {self.__view_name}{on_cluster}{refresh}{append} TO {self.__destination_table_name} ({columns}) AS {self.__query};"


class RenameTable(SqlOperation):
    def __init__(
        self,
        storage_set: StorageSetKey,
        old_table_name: str,
        new_table_name: str,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__old_table_name = old_table_name
        self.__new_table_name = new_table_name

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return f"RENAME TABLE {self.__old_table_name} TO {self.__new_table_name}{on_cluster};"


class DropTable(SqlOperation):
    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        target: OperationTarget = OperationTarget.UNSET,
    ) -> None:
        super().__init__(storage_set, target=target)
        self.table_name = table_name

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return f"DROP TABLE IF EXISTS {self.table_name}{on_cluster} SYNC;"


class TruncateTable(SqlOperation):
    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        target: OperationTarget = OperationTarget.UNSET,
    ) -> None:
        super().__init__(storage_set, target=target)
        self.__storage_set = storage_set
        self.__table_name = table_name

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return f"TRUNCATE TABLE IF EXISTS {self.__table_name}{on_cluster};"


class ModifyTableTTL(SqlOperation):
    """
    Modify TTL of a table
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        reference_column: str,
        ttl_days: int,
        materialize_ttl_on_modify: bool = False,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        self.__materialize_ttl_on_modify = 1 if materialize_ttl_on_modify else 0
        super().__init__(
            storage_set,
            target,
            {"materialize_ttl_on_modify": self.__materialize_ttl_on_modify},
        )
        self.__table_name = table_name
        self.__reference_column = reference_column
        self.__ttl_days = ttl_days

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return (
            f"ALTER TABLE {self.__table_name}{on_cluster} MODIFY TTL "
            f"{self.__reference_column} + "
            f"toIntervalDay({self.__ttl_days});"
        )


class RemoveTableTTL(SqlOperation):
    """
    Remove TTL from a table.
    NOTE: This cannot be used right now since Clickhouse version 20.3 does not
    support REMOVE TTL command
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} REMOVE TTL;"


class AddColumn(RetryOnSyncError, SqlOperation):
    """
    Adds a column to a table.

    The `after` value represents the name of the existing column after which the
    new column will be added. If no value is passed, it will be added in the last
    position. There is no way to add a column at the start of the table.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        column: Column[MigrationModifiers],
        after: str | None = None,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.table_name = table_name
        self.column = column
        self.__after = after

    def format_sql(self) -> str:
        column = self.column.for_schema()
        optional_after_clause = f" AFTER {self.__after}" if self.__after else ""
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.table_name}{on_cluster} ADD COLUMN IF NOT EXISTS {column}{optional_after_clause};"

    def get_reverse(self) -> DropColumn:
        return DropColumn(
            storage_set=self.storage_set,
            table_name=self.table_name,
            column_name=self.column.name,
            target=self.target,
        )

    def __repr__(self) -> str:
        return f"AddColumn(storage_set={repr(self.storage_set)}, table_name={repr(self.table_name)}, column={repr(self.column)}, after={repr(self.__after)}, target={repr(self.target)})"


class AddSortingKeyColumn(RetryOnSyncError, SqlOperation):
    """
    Adds a column to a table and sets the table's sorting key to `order_by`, in
    one ALTER.

    ClickHouse only lets a sorting key gain a column that the same ALTER adds,
    and only at the end of the key, so `order_by` must be the current sorting
    key followed by the new column. The primary key does not change. For a
    ReplacingMergeTree the sorting key is also the deduplication key, so this is
    how a new column becomes part of it.

    Running it again once the column exists changes nothing.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        column: Column[MigrationModifiers],
        order_by: str,
        after: str | None = None,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.table_name = table_name
        self.column = column
        self.order_by = order_by
        self.__after = after

    def format_sql(self) -> str:
        column = self.column.for_schema()
        optional_after_clause = f" AFTER {self.__after}" if self.__after else ""
        on_cluster = self._get_on_cluster_clause()
        return (
            f"ALTER TABLE {self.table_name}{on_cluster} "
            f"ADD COLUMN IF NOT EXISTS {column}{optional_after_clause}, "
            f"MODIFY ORDER BY {self.order_by};"
        )

    def __repr__(self) -> str:
        return f"AddSortingKeyColumn(storage_set={repr(self.storage_set)}, table_name={repr(self.table_name)}, column={repr(self.column)}, order_by={repr(self.order_by)}, after={repr(self.__after)}, target={repr(self.target)})"


class ModifyOrderBy(RetryOnSyncError, SqlOperation):
    """
    Sets the sorting key of a table.

    ClickHouse only allows dropping columns from the end of the sorting key, or
    adding columns that the same ALTER adds (see AddSortingKeyColumn). The
    primary key must stay a prefix of the sorting key. Use this to reverse
    AddSortingKeyColumn before dropping its column.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        order_by: str,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.table_name = table_name
        self.order_by = order_by

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.table_name}{on_cluster} MODIFY ORDER BY {self.order_by};"

    def __repr__(self) -> str:
        return f"ModifyOrderBy(storage_set={repr(self.storage_set)}, table_name={repr(self.table_name)}, order_by={repr(self.order_by)}, target={repr(self.target)})"


class DropColumn(RetryOnSyncError, SqlOperation):
    """
    Drops a column from a table.

    The data from that column will be removed from the filesystem, so this command
    should only be performed once the column is no longer being referenced anywhere.

    You cannot drop a column that is part of the the primary key or the sampling
    key in the engine expression.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        column_name: str,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.table_name = table_name
        self.column_name = column_name

    def format_sql(self) -> str:
        on_cluster = self._get_on_cluster_clause()
        return (
            f"ALTER TABLE {self.table_name}{on_cluster} DROP COLUMN IF EXISTS {self.column_name};"
        )

    def __repr__(self) -> str:
        return f"DropColumn(storage_set={repr(self.storage_set)}, table_name={repr(self.table_name)}, column_name={repr(self.column_name)}, target={repr(self.target)})"


class ModifyColumn(RetryOnSyncError, SqlOperation):
    """
    Modify a column in a table.

    For columns that are included in the primary key, you can only change the type
    if it doesn't modify the data. e.g. You can add values to an Enum or change a
    type from DateTime to UInt32.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        column: Column[MigrationModifiers],
        ttl_month: tuple[str, int] | None = None,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__column = column
        self.__ttl_month = ttl_month

    def format_sql(self) -> str:
        column = self.__column.for_schema()
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} MODIFY COLUMN {column}{self.optional_ttl_clause};"

    def get_column(self) -> Column[MigrationModifiers]:
        return self.__column

    def get_table_name(self) -> str:
        return self.__table_name

    @property
    def optional_ttl_clause(self) -> str:
        if self.__ttl_month is None:
            return ""

        ttl_column, ttl_month = self.__ttl_month
        return f" TTL {ttl_column} + INTERVAL {ttl_month} MONTH"


class ModifyTableSettings(SqlOperation):
    """
    Modify the settings of a table.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        settings: Mapping[str, Any],
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__settings = settings

    def format_sql(self) -> str:
        settings = ", ".join(f"{k} = {v}" for k, v in self.__settings.items())
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} MODIFY SETTING {settings};"


class ResetTableSettings(SqlOperation):
    """
    Reset the settings of a table to the default values.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        settings: Sequence[str],
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__settings = settings

    def format_sql(self) -> str:
        settings = ", ".join(self.__settings)
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} RESET SETTING {settings};"


class AddIndex(SqlOperation):
    """
    Adds an index.

    Only works with the MergeTree family of tables.

    In ClickHouse versions prior to 20.1.2.4, this requires setting
    allow_experimental_data_skipping_indices = 1
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        index_name: str,
        index_expression: str,
        index_type: str,
        granularity: int,
        after: str | None = None,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__index_name = index_name
        self.__index_expression = index_expression
        self.__index_type = index_type
        self.__granularity = granularity
        self.__after = after

    def format_sql(self) -> str:
        optional_after_clause = f" AFTER {self.__after}" if self.__after else ""
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} ADD INDEX IF NOT EXISTS {self.__index_name} {self.__index_expression} TYPE {self.__index_type} GRANULARITY {self.__granularity}{optional_after_clause};"


@dataclass
class AddIndicesData:
    name: str  # e.g.: bf_index
    expression: str  # e.g.: mapKeys(my_map)
    type: str  # e.g.: bloom_filter(0.1)
    granularity: int  # e.g.: 4


class AddIndices(SqlOperation):
    """
    Adds an index.

    Only works with the MergeTree family of tables.

    In ClickHouse versions prior to 20.1.2.4, this requires setting
    allow_experimental_data_skipping_indices = 1
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        indices: Sequence[AddIndicesData],
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__indices = indices

    def format_sql(self) -> str:
        statements = [
            f"ADD INDEX IF NOT EXISTS {idx.name} {idx.expression} TYPE {idx.type} GRANULARITY {idx.granularity}"
            for idx in self.__indices
        ]
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} {', '.join(statements)};"


class DropIndex(RetryOnSyncError, SqlOperation):
    """
    Drops an index.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        index_name: str,
        target: OperationTarget = OperationTarget.UNSET,
        run_async: bool = False,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__index_name = index_name
        self.__run_async = run_async

    def format_sql(self) -> str:
        settings = ""
        if self.__run_async:
            settings = " SETTINGS mutations_sync=0"
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} DROP INDEX IF EXISTS {self.__index_name}{settings};"


class DropIndices(RetryOnSyncError, SqlOperation):
    """
    Drops many indices.
    Only works with the MergeTree family of tables.
    In ClickHouse versions prior to 20.1.2.4, this requires setting
    allow_experimental_data_skipping_indices = 1
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        table_name: str,
        indices: Sequence[str],
        target: OperationTarget = OperationTarget.UNSET,
        run_async: bool = False,
    ):
        super().__init__(storage_set, target=target)
        self.__table_name = table_name
        self.__indices = indices
        self.__run_async = run_async

    def format_sql(self) -> str:
        settings = ""
        if self.__run_async:
            settings = " SETTINGS mutations_sync=0, alter_sync=0"
        statements = [f"DROP INDEX IF EXISTS {idx}" for idx in self.__indices]
        on_cluster = self._get_on_cluster_clause()
        return f"ALTER TABLE {self.__table_name}{on_cluster} {', '.join(statements)}{settings};"


class InsertIntoSelect(SqlOperation):
    """
    Inserts the results of a select query. Source and destination tables must be
    on the same storage set (and cluster). Data is inserted from src_columns to
    dest_columns based on the order of the src and dest columns provided.

    This operation may not be very performant if data is inserted into several partitions
    at once. It may be better to group data by partition key and insert in batches.

    NOTE: This is a DML operation, not DDL, so it uses per-node execution instead of
    ON CLUSTER syntax.
    """

    def __init__(
        self,
        storage_set: StorageSetKey,
        dest_table_name: str,
        dest_columns: Sequence[str],
        src_table_name: str,
        src_columns: Sequence[str],
        prewhere: str | None = None,
        order_by: str | None = None,
        limit: int | None = None,
        offset: int | None = None,
        where: str | None = None,
        target: OperationTarget = OperationTarget.UNSET,
    ):
        super().__init__(storage_set, target=target)
        self.__dest_table_name = dest_table_name
        self.__dest_columns = dest_columns
        self.__src_table_name = src_table_name
        self.__src_columns = src_columns
        self.__prewhere = prewhere
        self.__order_by = order_by
        self.__limit = limit
        self.__offset = offset
        self.__where = where

    def execute(self) -> None:
        self._execute_per_node()

    def format_sql(self) -> str:
        src_columns = ", ".join(self.__src_columns)
        dest_columns = ", ".join(self.__dest_columns)

        if self.__prewhere:
            prewhere_clause = f" PREWHERE {self.__prewhere}"
        else:
            prewhere_clause = ""

        if self.__where:
            where_clause = f" WHERE {self.__where}"
        else:
            where_clause = ""

        limit_clause = f" LIMIT {self.__limit}" if self.__limit else ""
        order_by_clause = f" ORDER BY {self.__order_by}" if self.__order_by else ""
        offset_clause = f" OFFSET {self.__offset}" if self.__offset else ""

        return (
            f"INSERT INTO {self.__dest_table_name} ({dest_columns}) SELECT {src_columns} FROM {self.__src_table_name}{prewhere_clause}{where_clause}"
            + f"{order_by_clause}{limit_clause}{offset_clause};"
        )


class GenericOperation(ABC):
    @abstractmethod
    def execute(self, logger: logging.Logger) -> None:
        raise NotImplementedError

    @abstractmethod
    def execute_new_node(
        self,
        storage_sets: Sequence[StorageSetKey],
        node_type: cluster.ClickhouseNodeType,
        clickhouse: ClickhousePool,
    ) -> None:
        raise NotImplementedError

    @abstractmethod
    def description(self) -> str | None:
        raise NotImplementedError


class RunPython(GenericOperation):
    """
    `new_node_func` should only be provided in the (probably rare)
    scenario where there is a Python script that must be rerun anytime
    another ClickHouse node is added to the cluster.
    """

    def __init__(
        self,
        func: Callable[[logging.Logger], None],
        new_node_func: Callable[[Sequence[StorageSetKey]], None] | None = None,
        description: str | None = None,
    ) -> None:
        self.__func = func
        self.__new_node_func = new_node_func
        self.__description = description

    def execute(self, logger: logging.Logger) -> None:
        self.__func(logger)

    def execute_new_node(
        self,
        storage_sets: Sequence[StorageSetKey],
        node_type: cluster.ClickhouseNodeType,
        clickhouse: ClickhousePool,
    ) -> None:
        if self.__new_node_func is not None:
            self.__new_node_func(storage_sets)

    def description(self) -> str | None:
        return self.__description


class RunSqlAsCode(GenericOperation):
    """
    A wrapper around SqlOperation that can be used to run additional code
    directly before execution, to determine which kind of operation should be
    returned.
    """

    def __init__(
        self,
        operation_function: SqlOperation | Callable[[ClickhousePool | None], SqlOperation],
    ) -> None:
        self.__operation_function = operation_function

    def _get_operation(self, clickhouse: ClickhousePool | None) -> SqlOperation:
        if callable(self.__operation_function):
            return self.__operation_function(clickhouse)
        return self.__operation_function

    def execute(self, logger: logging.Logger) -> None:
        self._get_operation(None).execute()

    def execute_new_node(
        self,
        storage_sets: Sequence[StorageSetKey],
        node_type: cluster.ClickhouseNodeType,
        clickhouse: ClickhousePool,
    ) -> None:
        operation = self._get_operation(clickhouse)
        if node_type == cluster.ClickhouseNodeType.LOCAL:
            if operation.target != OperationTarget.LOCAL:
                return
        else:
            if operation.target != OperationTarget.DISTRIBUTED:
                return

        if operation._storage_set in storage_sets:
            sql = operation.format_sql()
            logger.info(f"Executing {sql}")
            clickhouse.command(sql)

    def description(self) -> str | None:
        return self._get_operation(None).format_sql()
