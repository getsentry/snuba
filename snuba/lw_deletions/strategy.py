import hashlib
import json
import logging
import time
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from typing import TypeVar

import rapidjson
from arroyo.backends.kafka import KafkaPayload
from arroyo.processing.strategies import (
    CommitOffsets,
    ProcessingStrategy,
    ProcessingStrategyFactory,
)
from arroyo.processing.strategies.abstract import MessageRejected
from arroyo.types import BaseValue, Commit, Message, Partition
from sentry_sdk import logger as sentry_logger

from snuba import settings
from snuba.attribution import AppID
from snuba.attribution.attribution_info import AttributionInfo
from snuba.clickhouse.errors import ClickhouseError
from snuba.clickhouse.query import Query
from snuba.clusters.cluster import ClickhouseClientSettings
from snuba.datasets.schemas.tables import TableSchema
from snuba.datasets.storage import WritableTableStorage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.lw_deletions.batching import BatchStepCustom, NoBatchStep, ValuesBatch
from snuba.lw_deletions.formatters import Formatter
from snuba.lw_deletions.types import ConditionsBag
from snuba.query.allocation_policies import AllocationPolicyViolations
from snuba.query.conditions import combine_and_conditions
from snuba.query.dsl import column, equals, literal
from snuba.query.expressions import Expression, FunctionCall
from snuba.query.query_settings import HTTPQuerySettings
from snuba.redis import RedisClientKey, get_redis_client
from snuba.state.sentry_options import get_mapped_option, get_option
from snuba.utils.metrics import MetricsBackend
from snuba.web import QueryException
from snuba.web.bulk_delete_query import construct_or_conditions, construct_query
from snuba.web.constants import (
    LW_DELETE_NON_RETRYABLE_CLICKHOUSE_ERROR_CODES,
    LW_DELETE_RETRYABLE_CLICKHOUSE_ERROR_CODES,
)
from snuba.web.delete_query import (
    TooManyOngoingMutationsError,
    _execute_query,
    _num_parts_currently_mutating,
)

TPayload = TypeVar("TPayload")

logger = logging.getLogger(__name__)

# retries for one batch before the consumer crashes
MAX_RETRYABLE_CLICKHOUSE_ERRORS = 3


class LWDeleteQueryException(Exception):
    pass


class FormatQuery(ProcessingStrategy[ValuesBatch[KafkaPayload]]):
    def __init__(
        self,
        next_step: ProcessingStrategy[ValuesBatch[KafkaPayload]],
        storage: WritableTableStorage,
        formatter: Formatter,
        metrics: MetricsBackend,
    ) -> None:
        self.__next_step = next_step
        self.__storage = storage
        self.__storage_name = storage.get_storage_key().value
        self.__cluster_name = self.__storage.get_cluster().get_clickhouse_cluster_name()
        deletion_settings = storage.get_deletion_settings()
        self.__tables = deletion_settings.tables
        self.__partition_column = deletion_settings.partition_column
        self.__formatter: Formatter = formatter
        self.__metrics = metrics
        self.__last_ongoing_mutations_check: float | None = None
        self.__redis_client = get_redis_client(RedisClientKey.CONFIG)
        self.__retryable_errors = 0

    def poll(self) -> None:
        self.__next_step.poll()

    # TODO: _filter_allowed_conditions is for EAP testing purposes, this should be removed after launch
    def _filter_allowed_conditions(
        self, conditions: Sequence[ConditionsBag]
    ) -> Sequence[ConditionsBag]:
        if self.__storage.get_storage_key() not in (StorageKey.EAP_ITEMS, StorageKey.EAP_ITEMS_2):
            return conditions

        str_config = get_option("org_ids_delete_allowlist", "")
        if not str_config:
            return conditions  # allowlist not set → allow all

        org_ids_delete_allowlist = {int(org_id) for org_id in str_config.split(",")}

        allowed = []
        for cond in conditions:
            query_org_ids = [
                int(org_id) for org_id in cond.column_conditions.get("organization_id", [])
            ]
            assert len(query_org_ids) > 0, "No organization IDs found in conditions"
            if org_ids_delete_allowlist.issuperset(query_org_ids):
                allowed.append(cond)
            else:
                self.__metrics.increment("delete_skipped")
                sentry_logger.info(
                    "snuba.delete.eap_skipped",
                    attributes={
                        "organization_ids": ",".join(map(str, query_org_ids)),
                        "project_ids": ",".join(
                            map(str, cond.column_conditions.get("project_id", []))
                        ),
                        "reason": "org_not_in_allowlist",
                    },
                )
        return allowed

    def submit(self, message: Message[ValuesBatch[KafkaPayload]]) -> None:
        decode_messages = [rapidjson.loads(m.payload.value) for m in message.value.payload]
        conditions = self.__formatter.format(decode_messages)

        allowed_conditions = self._filter_allowed_conditions(conditions)

        try:
            if allowed_conditions:
                self._execute_delete(allowed_conditions)
        except TooManyOngoingMutationsError:
            # backpressure is applied while we wait for the
            # currently ongoing mutations to finish
            self.__metrics.increment("too_many_ongoing_mutations")
            sentry_logger.info(
                "snuba.delete.eap_delayed",
                attributes={"storage": self.__storage_name, "reason": "too_many_ongoing_mutations"},
            )
            raise MessageRejected from None
        except QueryException as err:
            cause = err.__cause__
            if isinstance(cause, AllocationPolicyViolations):
                self.__metrics.increment("allocation_policy_violation")
                sentry_logger.info(
                    "snuba.delete.eap_delayed",
                    attributes={"storage": self.__storage_name, "reason": "allocation_policy"},
                )
                raise MessageRejected from None
            if (
                isinstance(cause, ClickhouseError)
                and cause.code in LW_DELETE_RETRYABLE_CLICKHOUSE_ERROR_CODES
            ):
                # retry the batch later through backpressure. Deletes are
                # idempotent, so running one again is safe.
                self.__retryable_errors += 1
                self.__metrics.increment("retryable_clickhouse_error")
                if self.__retryable_errors > MAX_RETRYABLE_CLICKHOUSE_ERRORS:
                    sentry_logger.error(
                        "snuba.delete.eap_failed",
                        attributes={
                            "storage": self.__storage_name,
                            "organization_ids": ",".join(
                                str(o)
                                for c in allowed_conditions
                                for o in c.column_conditions.get("organization_id", [])
                            ),
                            "project_ids": ",".join(
                                str(p)
                                for c in allowed_conditions
                                for p in c.column_conditions.get("project_id", [])
                            ),
                            "error": type(cause).__name__,
                        },
                    )
                    raise LWDeleteQueryException(err.message) from err
                raise MessageRejected from None

        self.__retryable_errors = 0

        self.__next_step.submit(message)

    def _get_attribute_info(self) -> AttributionInfo:
        return AttributionInfo(
            app_id=AppID("lw-deletes"),
            # concurrent allocation policies requires project or org id
            tenant_ids={"project_id": 1},
            referrer="lw-deletes",
            team=None,
            feature=None,
            parent_api=None,
        )

    def _conditions_hash(self, conditions: Sequence[ConditionsBag]) -> str:
        parts = []
        for c in conditions:
            parts.append(json.dumps(dict(c.column_conditions), sort_keys=True))
            if c.attribute_conditions:
                parts.append(
                    json.dumps(
                        {
                            "item_type": c.attribute_conditions.item_type,
                            "attributes": {
                                k: [v[0].type, v[0].name, v[1]]
                                for k, v in c.attribute_conditions.attributes.items()
                            },
                        },
                        sort_keys=True,
                    )
                )
        parts.sort()
        return hashlib.md5("|".join(parts).encode()).hexdigest()[:16]

    def _get_partition_dates(self, table: str) -> list[str]:
        from snuba.util import decode_part_str

        cluster = self.__storage.get_cluster()
        database = cluster.get_database()

        node = cluster.get_local_nodes()[0]
        connection = cluster.get_node_connection(ClickhouseClientSettings.CLEANUP, node)

        response = connection.execute(
            """
            SELECT DISTINCT partition
            FROM system.parts
            WHERE database = %(database)s
            AND table = %(table)s
            AND active = 1
            """,
            {"database": database, "table": table},
        )

        schema = self.__storage.get_schema()
        assert isinstance(schema, TableSchema)
        partition_format = schema.get_partition_format()
        assert partition_format is not None
        parts = [decode_part_str(part, partition_format) for (part,) in response.results]

        now = datetime.now()
        min_date = (now - timedelta(days=365)).date()
        max_date = (now + timedelta(days=7)).date()
        all_dates = sorted({part.date.strftime("%Y-%m-%d") for part in parts})
        valid_dates = [
            d for d in all_dates if min_date <= datetime.strptime(d, "%Y-%m-%d").date() <= max_date
        ]
        skipped = len(all_dates) - len(valid_dates)
        if skipped:
            self.__metrics.increment(
                "partition_date_filtered", value=skipped, tags={"table": table}
            )
        return valid_dates

    def _execute_delete(self, conditions: Sequence[ConditionsBag]) -> None:
        self._check_ongoing_mutations()
        query_settings = HTTPQuerySettings()
        # starting in 24.4 the default is 2; -1 (the schema default) means
        # "unset", leaving ClickHouse's own default in place.
        lw_sync = get_option("lightweight_deletes_sync", -1)
        if lw_sync >= 0:
            query_settings.push_clickhouse_setting("lightweight_deletes_sync", lw_sync)

        lw_updates_enabled = get_option("lightweight_delete_mode", "")
        if lw_updates_enabled:
            mode = (
                lw_updates_enabled
                if lw_updates_enabled
                in ("alter_update", "lightweight_update", "lightweight_update_force")
                else "lightweight_update"
            )
            # Options for `lightweight_delete_mode` setting:
            # alter_update - run ALTER UPDATE query that creates a heavyweight mutation.
            # lightweight_update - run lightweight update if possible, run ALTER UPDATE otherwise.
            # lightweight_update_force - run lightweight update if possible, throw otherwise.
            query_settings.push_clickhouse_setting("lightweight_delete_mode", mode)

        split_enabled = bool(
            self.__partition_column
            and get_mapped_option("lw_deletes_split_by_partition", self.__storage_name, 0)
        )

        for table in self.__tables:
            where_clause = construct_or_conditions(self.__storage, conditions)
            if split_enabled:
                self._execute_delete_by_partition(table, where_clause, query_settings, conditions)
            else:
                query = construct_query(self.__storage, table, where_clause)
                self._execute_single_delete(table, query, query_settings, conditions)

    def _execute_delete_by_partition(
        self,
        table: str,
        where_clause: Expression,
        query_settings: HTTPQuerySettings,
        conditions: Sequence[ConditionsBag],
    ) -> None:
        assert self.__partition_column is not None
        partition_dates = self._get_partition_dates(table)
        if not partition_dates:
            logger.warning(
                "No partitions found for table %s, falling back to un-split delete",
                table,
            )
            query = construct_query(self.__storage, table, where_clause)
            self._execute_single_delete(table, query, query_settings, conditions)
            return

        cond_hash = self._conditions_hash(conditions)
        tracking_key = f"lw_delete_partitions:{self.__storage_name}:{cond_hash}"
        ttl = settings.LW_DELETES_PARTITION_TRACKING_TTL

        for partition_date in partition_dates:
            member = f"{table}:{partition_date}"
            days_delta = (datetime.strptime(partition_date, "%Y-%m-%d") - datetime.now()).days
            partition_week = str(days_delta // 7)
            if self.__redis_client.sismember(tracking_key, member):
                self.__metrics.increment(
                    "partition_delete_skipped",
                    tags={"table": table, "partition_week": partition_week},
                )
                logger.info(
                    "Skipping already-tracked partition %s for table %s",
                    partition_date,
                    table,
                )
                sentry_logger.info(
                    "snuba.delete.eap_skipped",
                    attributes={
                        "storage": self.__storage_name,
                        "organization_ids": ",".join(
                            str(o)
                            for c in conditions
                            for o in c.column_conditions.get("organization_id", [])
                        ),
                        "project_ids": ",".join(
                            str(p)
                            for c in conditions
                            for p in c.column_conditions.get("project_id", [])
                        ),
                        "table": table,
                        "partition_date": partition_date,
                        "reason": "partition_already_deleted",
                    },
                )
                continue

            self._check_ongoing_mutations(skip_throttle=True)
            partition_condition = equals(
                FunctionCall(None, "toMonday", (column(self.__partition_column),)),
                literal(partition_date),
            )
            partition_where = combine_and_conditions([where_clause, partition_condition])
            query = construct_query(self.__storage, table, partition_where)
            self._execute_single_delete(
                table, query, query_settings, conditions, partition_week=partition_week
            )
            self.__metrics.increment(
                "partition_delete_executed",
                tags={"table": table, "partition_week": partition_week},
            )
            self.__redis_client.sadd(tracking_key, member)

        self.__redis_client.expire(tracking_key, ttl)

    def _execute_single_delete(
        self,
        table: str,
        query: Query,
        query_settings: HTTPQuerySettings,
        conditions: Sequence[ConditionsBag],
        partition_week: str | None = None,
    ) -> None:
        tags = {"table": table}
        if partition_week:
            tags["partition_week"] = partition_week
        labels = {
            **tags,
            "storage": self.__storage_name,
            "organization_ids": ",".join(
                str(o) for c in conditions for o in c.column_conditions.get("organization_id", [])
            ),
            "project_ids": ",".join(
                str(p) for c in conditions for p in c.column_conditions.get("project_id", [])
            ),
        }
        start = time.time()
        try:
            _execute_query(
                query=query,
                storage=self.__storage,
                cluster_name=self.__cluster_name,
                table=table,
                attribution_info=self._get_attribute_info(),
                query_settings=query_settings,
            )
            self.__metrics.timing(
                "execute_delete_query_ms",
                (time.time() - start) * 1000,
                tags=tags,
            )
            sentry_logger.info("snuba.delete.eap_deleted", attributes=labels)
        except QueryException as exc:
            self.__metrics.increment("execute_delete_query_failed", tags=tags)
            cause = exc.__cause__
            if (
                isinstance(cause, ClickhouseError)
                and cause.code in LW_DELETE_RETRYABLE_CLICKHOUSE_ERROR_CODES
            ):
                # submit retries it, and logs eap_failed if the retries run out
                raise
            sentry_logger.error(
                "snuba.delete.eap_failed",
                attributes={**labels, "error": type(cause or exc).__name__},
            )
            if isinstance(cause, ClickhouseError):
                if cause.code in LW_DELETE_NON_RETRYABLE_CLICKHOUSE_ERROR_CODES:
                    logger.exception("Error running delete query %r", exc)
                else:
                    raise LWDeleteQueryException(exc.message) from exc

    def _check_ongoing_mutations(self, skip_throttle: bool = False) -> None:
        now = time.time()
        if (
            not skip_throttle
            and self.__last_ongoing_mutations_check is not None
            and now - self.__last_ongoing_mutations_check < 1.0
        ):
            raise TooManyOngoingMutationsError(
                "ongoing mutations check is throttled to once per second"
            )
        start = time.time()
        parts_mutating = _num_parts_currently_mutating(self.__storage.get_cluster())
        self.__last_ongoing_mutations_check = time.time()
        max_parts_mutating = get_option(
            "max_parts_mutating_for_delete", settings.MAX_PARTS_MUTATING_FOR_DELETE
        )
        self.__metrics.timing("ongoing_mutations_query_ms", (time.time() - start) * 1000)
        if parts_mutating > max_parts_mutating:
            raise TooManyOngoingMutationsError(
                f"{parts_mutating} parts mutating is above max: {max_parts_mutating} "
            )

    def close(self) -> None:
        self.__next_step.close()

    def terminate(self) -> None:
        self.__next_step.terminate()

    def join(self, timeout: float | None = None) -> None:
        self.__next_step.join(timeout)


def increment_by(message: BaseValue[KafkaPayload]) -> int:
    rows_to_delete = rapidjson.loads(message.payload.value)["rows_to_delete"]
    assert isinstance(rows_to_delete, int)
    return rows_to_delete


class LWDeletionsConsumerStrategyFactory(ProcessingStrategyFactory[KafkaPayload]):
    """
    The factory manages the lifecycle of the `ProcessingStrategy`.
    A strategy is created every time new partitions are assigned to the
    consumer, while it is destroyed when partitions are revoked or the
    consumer is closed
    """

    def __init__(
        self,
        max_batch_size: int,
        max_batch_time_ms: int,
        storage: WritableTableStorage,
        formatter: Formatter,
        metrics: MetricsBackend,
        no_batch: bool = False,
    ) -> None:
        self.max_batch_size = max_batch_size
        self.max_batch_time_ms = max_batch_time_ms
        self.storage = storage
        self.formatter = formatter
        self.metrics = metrics
        self.no_batch = no_batch

    def create_with_partitions(
        self,
        commit: Commit,
        partitions: Mapping[Partition, int],
    ) -> ProcessingStrategy[KafkaPayload]:
        format_query = FormatQuery(
            CommitOffsets(commit), self.storage, self.formatter, self.metrics
        )
        if self.no_batch:
            step: ProcessingStrategy[KafkaPayload] = NoBatchStep(next_step=format_query)
        else:
            step = BatchStepCustom(
                max_batch_size=self.max_batch_size,
                max_batch_time=(self.max_batch_time_ms / 1000),
                next_step=format_query,
                increment_by=increment_by,
            )
        return step
