from __future__ import annotations

import atexit
import functools
import logging
import os
import time
from collections.abc import Callable, Mapping, MutableMapping, MutableSequence, Sequence
from datetime import datetime
from typing import (
    Any,
)
from uuid import UUID

import jsonschema
import sentry_sdk
import simplejson as json
from arroyo.backends.kafka import KafkaPayload
from arroyo.types import BrokerValue, Message, Partition, Topic
from flask import (
    Flask,
    Request,
    Response,
    jsonify,
    make_response,
    redirect,
    render_template,
)
from flask import request as http_request
from flask_compress import Compress
from sentry_protos.snuba.v1.error_pb2 import Error as ErrorProto
from sentry_sdk import traces
from werkzeug import Response as WerkzeugResponse
from werkzeug.exceptions import InternalServerError

from snuba import settings, util
from snuba.clickhouse.errors import ClickhouseError
from snuba.clickhouse.http import JSONRowEncoder
from snuba.clickhouse.pool import ClickhousePool
from snuba.clusters.cluster import ClickhouseClientSettings, ClickhouseCluster, ClickhouseNode
from snuba.cogs.accountant import close_cogs_recorder
from snuba.consumers.types import KafkaMessageMetadata
from snuba.datasets.dataset import Dataset
from snuba.datasets.entities.factory import get_entity_name
from snuba.datasets.entity import Entity
from snuba.datasets.entity_subscriptions.validators import InvalidSubscriptionError
from snuba.datasets.factory import InvalidDatasetError, get_dataset, get_dataset_name
from snuba.datasets.schemas.tables import TableSchema
from snuba.datasets.storage import StorageNotAvailable, WritableTableStorage
from snuba.query.allocation_policies import AllocationPolicyViolations
from snuba.query.exceptions import (
    InvalidQueryException,
    QueryPlanException,
    TooManyDeleteRowsException,
)
from snuba.query.query_settings import HTTPQuerySettings
from snuba.redis import all_redis_clients
from snuba.request.exceptions import InvalidJsonRequestException, JsonDecodeException
from snuba.request.schema import RequestSchema
from snuba.state.rate_limit import RateLimitExceeded
from snuba.subscriptions.codecs import SubscriptionDataCodec
from snuba.subscriptions.data import PartitionId
from snuba.subscriptions.subscription import SubscriptionCreator, SubscriptionDeleter
from snuba.utils.health_info import (
    get_health_info,
    metrics,
)
from snuba.utils.metrics.timer import Timer
from snuba.utils.metrics.util import with_span
from snuba.utils.sentry import SENTRY_OP, set_tag_and_attribute
from snuba.web import QueryException, QueryTooLongException
from snuba.web.bulk_delete_query import delete_from_storage as bulk_delete_from_storage
from snuba.web.constants import get_http_status_for_clickhouse_error
from snuba.web.converters import DatasetConverter, EntityConverter, StorageConverter
from snuba.web.delete_query import DeletesNotEnabledError, TooManyOngoingMutationsError
from snuba.web.query import parse_and_run_query
from snuba.web.rpc import run_rpc_handler
from snuba.writer import BatchWriterEncoderWrapper, WriterTableRow

logger = logging.getLogger("snuba.api")

# Flask wants a Dict, not a Mapping
RespTuple = tuple[str, int, dict[Any, Any]]


def truncate_dataset(dataset: Dataset) -> None:
    for entity in dataset.get_all_entities():
        for storage in entity.get_all_storages():
            cluster = storage.get_cluster()
            nodes = [*cluster.get_local_nodes(), *cluster.get_distributed_nodes()]
            for node in nodes:
                clickhouse = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)

                database = cluster.get_database()

                schema = storage.get_schema()

                if not isinstance(schema, TableSchema):
                    return

                table = schema.get_local_table_name()

                clickhouse.command(f"TRUNCATE TABLE IF EXISTS {database}.{table}")


def _tables_that_may_have_data(connection: ClickhousePool, database: str) -> set[str]:
    """Tables with at least one active part, plus every table that isn't a MergeTree.

    Count parts, not rows: an insert whose rows all hit their TTL can leave an active
    part with no rows. Other engines don't list parts in system.parts, so they
    always count as having data.
    """
    rows = connection.execute(
        """
        SELECT name FROM system.tables
        WHERE database = %(database)s
        AND (
            NOT endsWith(engine, 'MergeTree')
            OR name IN (
                SELECT table FROM system.parts WHERE database = %(database)s AND active
            )
        )
        """,
        {"database": database},
    )
    return {name for (name,) in rows.results}


def reset_datasets(datasets: Sequence[Dataset]) -> list[str]:
    """Empty the tables of several datasets and flush Redis, for test resets.

    Unlike calling truncate_dataset once per dataset, this truncates each
    physical table once even when datasets share it, skips tables that have no
    data, and flushes each Redis client once. Returns the truncated tables as
    database.table.
    """
    # Clusters can point at the same server and database, so group by those.
    targets: dict[tuple[str, int, str], tuple[ClickhouseCluster, ClickhouseNode, set[str]]] = {}
    for dataset in datasets:
        for entity in dataset.get_all_entities():
            for storage in entity.get_all_storages():
                schema = storage.get_schema()
                if not isinstance(schema, TableSchema):
                    continue
                cluster = storage.get_cluster()
                database = cluster.get_database()
                for node in [*cluster.get_local_nodes(), *cluster.get_distributed_nodes()]:
                    key = (node.host_name, node.port, database)
                    if key not in targets:
                        targets[key] = (cluster, node, set())
                    targets[key][2].add(schema.get_local_table_name())

    truncated = []
    for (_, _, database), (cluster, node, tables) in targets.items():
        clickhouse = cluster.get_node_connection(ClickhouseClientSettings.MIGRATE, node)
        for table in sorted(tables & _tables_that_may_have_data(clickhouse, database)):
            clickhouse.command(f"TRUNCATE TABLE IF EXISTS {database}.{table}")
            truncated.append(f"{database}.{table}")

    # Several client keys usually share one client.
    for redis_client in {id(c): c for c in all_redis_clients()}.values():
        redis_client.flushdb()

    return truncated


def _test_resets_allowed() -> bool:
    # DEBUG is True in base settings and must not enable these routes.
    # TESTING covers snuba's own pytest; an explicit DEBUG=1 env is what
    # getsentry CI and local docker-compose set to reset datasets.
    debug_explicitly_enabled = os.environ.get("DEBUG", "").lower() in ("1", "true")
    return settings.TESTING or debug_explicitly_enabled


_TEST_RESETS_FORBIDDEN: RespTuple = (
    "Drop is only allowed when TESTING is enabled or DEBUG=1 is set",
    403,
    {"Content-Type": "text/plain"},
)


def _add_compression_attrs(response: Response) -> Response:
    set_tag_and_attribute(
        "snuba.req_accept_encoding", http_request.headers.get("Accept-Encoding") or ""
    )
    set_tag_and_attribute("snuba.resp_encoding", response.headers.get("Content-Encoding") or "")
    set_tag_and_attribute("snuba.resp_mime_type", response.mimetype or "")
    span = traces.get_current_span()
    if span is not None and response.content_length is not None:
        span.set_attribute("snuba.resp_content_length", response.content_length)
    return response


def _configure_response_compression(app: Flask) -> None:
    """Compress large JSON query responses with zstd."""
    # register BEFORE Compress so it runs *after* compression (after_request = reverse order)
    app.after_request(_add_compression_attrs)
    app.config["COMPRESS_ALGORITHM"] = ["zstd"]
    app.config["COMPRESS_MIMETYPES"] = ["application/json"]  # only applies to json responses
    app.config["COMPRESS_MIN_SIZE"] = 1024  # skips compressions if response under this size
    app.config["COMPRESS_ZSTD_LEVEL"] = 3
    Compress(app)


application = Flask(__name__, static_url_path="")
application.testing = settings.TESTING
application.debug = settings.DEBUG
application.url_map.converters["dataset"] = DatasetConverter
application.url_map.converters["entity"] = EntityConverter
application.url_map.converters["storage"] = StorageConverter
_configure_response_compression(application)
atexit.register(close_cogs_recorder)


@application.errorhandler(InvalidJsonRequestException)
def handle_invalid_json(exception: InvalidJsonRequestException) -> Response:
    cause = getattr(exception, "__cause__", None)
    data: Mapping[str, Mapping[str, str | Sequence[str]]]
    if isinstance(cause, json.JSONDecodeError):
        data = {"error": {"type": "json", "message": str(cause)}}
    elif isinstance(cause, jsonschema.ValidationError):
        data = {
            "error": {
                "type": "schema",
                "message": cause.message,
                "path": list(cause.path),
                "schema": cause.schema,
            }
        }
    else:
        data = {"error": {"type": "request", "message": str(exception)}}

    def default_encode(value: Callable[..., str]) -> str:
        # XXX: This is necessary for rendering schema defaults values that are
        # generated by callables, rather than constants.
        if callable(value):
            return value()
        raise TypeError()

    return Response(
        json.dumps(data, indent=4, default=default_encode),
        400,
        {"Content-Type": "application/json"},
    )


@application.errorhandler(InvalidDatasetError)
def handle_invalid_dataset(exception: InvalidDatasetError) -> Response:
    data = {"error": {"type": "dataset", "message": str(exception)}}
    return Response(
        json.dumps(data, sort_keys=True, indent=4),
        404,
        {"Content-Type": "application/json"},
    )


@application.errorhandler(InvalidQueryException)
def handle_invalid_query(exception: InvalidQueryException) -> Response:
    # TODO: Remove this logging as soon as the query validation code is
    # mature enough that we can trust it.
    if exception.should_report:
        logger.warning("Invalid query", exc_info=exception)
    else:
        logger.info("Invalid query", exc_info=exception)

    # TODO: Add special cases with more structure for specific exceptions
    # if needed.
    return Response(
        json.dumps({"error": {"type": "invalid_query", "message": str(exception)}}, indent=4),
        400,
        {"Content-Type": "application/json"},
    )


@application.errorhandler(InternalServerError)
def handle_internal_server_error(exception: InternalServerError) -> Response:
    original = getattr(exception, "original_exception", None)

    if original is None:
        return Response(
            json.dumps(
                {"error": {"type": "internal_server_error", "message": str(exception)}},
                indent=4,
            ),
            500,
            {"Content-Type": "application/json"},
        )

    return Response(
        json.dumps(
            {"error": {"type": "internal_server_error", "message": str(original)}},
            indent=4,
        ),
        500,
        {"Content-Type": "application/json"},
    )


@application.route("/health_envoy")
def health_envoy() -> Response:
    """Always returns 200. The historical down-file drain mechanism (consulted
    here via uwsgi worker introspection) was retired with the granian migration
    in PR #7566 and is no longer used by ops infra. The endpoint is kept as a
    no-op so existing envoy callers don't 404 — remove once the envoy config no
    longer references it.
    """
    return Response(json.dumps({}), 200, {"Content-Type": "application/json"})


@application.route("/health")
def health() -> Response:
    thorough = http_request.args.get("thorough", False)
    health_info = get_health_info(thorough)

    return Response(health_info.body, health_info.status, health_info.content_type)


def parse_request_body(http_request: Request) -> dict[str, Any]:
    with traces.start_span(name="parse_request_body", attributes={SENTRY_OP: "parse"}):
        metrics.timing("http_request_body_length", len(http_request.data))
        try:
            body = json.loads(http_request.data)
            assert isinstance(body, dict)
            return body
        except json.JSONDecodeError as error:
            raise JsonDecodeException(str(error)) from error


def _trace_transaction(dataset_name: str) -> None:
    # Scope-level so every span in the request inherits them. Normalize missing
    # Referer once so the transaction name and referrer tag/attribute agree.
    referrer = http_request.referrer or ""
    set_tag_and_attribute("dataset", dataset_name)
    set_tag_and_attribute("referrer", referrer)

    # scope.transaction is None in stream mode; rebuild the name from the
    # endpoint (Flask's default transaction_style) and rename via the scope.
    endpoint = http_request.url_rule.endpoint if http_request.url_rule else "unknown"
    sentry_sdk.get_current_scope().set_transaction_name(f"{endpoint}__{dataset_name}__{referrer}")


def _set_snql_api_error_tags(body: dict[str, Any], http_referrer: str | None) -> None:
    """Annotate SnQL API errors with source, referrer, and tenant_ids.

    Failures here must not crash the request.
    """
    try:
        set_tag_and_attribute("source", "snql_api")

        referrer = http_referrer or body.get("tenant_ids", {}).get("referrer", "<unknown>")
        set_tag_and_attribute("referrer", referrer)

        tenant_ids = body.get("tenant_ids", {})
        if tenant_ids:
            sentry_sdk.set_context("tenant_ids", tenant_ids)
            for key, value in tenant_ids.items():
                if key != "referrer":
                    set_tag_and_attribute(f"tenant_id.{key}", str(value))
    except Exception as e:
        logger.warning("Failed to set Sentry tags/attributes for SnQL API", exc_info=e)


@application.route("/query", methods=["GET", "POST"])
@util.time_request("query")
def unqualified_query_view(*, timer: Timer) -> Response | str | WerkzeugResponse:
    if http_request.method == "GET":
        return redirect(f"/{settings.DEFAULT_DATASET_NAME}/query", code=302)
    if http_request.method == "POST":
        body = parse_request_body(http_request)
        dataset_name = str(body.pop("dataset", settings.DEFAULT_DATASET_NAME))
        _trace_transaction(dataset_name)
        return dataset_query(dataset_name, body, timer)
    raise AssertionError("unexpected fallthrough")


@application.route("/rpc/<name>/<version>", methods=["POST"])
def rpc(*, name: str, version: str) -> Response:
    result_proto = run_rpc_handler(name, version, http_request.data)
    if isinstance(result_proto, ErrorProto):
        return Response(result_proto.SerializeToString(), status=result_proto.code)
    return Response(result_proto.SerializeToString(), status=200)


@application.route("/<dataset:dataset>/snql", methods=["GET", "POST"])
@util.time_request("query")
def snql_dataset_query_view(*, dataset: Dataset, timer: Timer) -> Response | str:
    if http_request.method == "GET":
        schema = RequestSchema.build(HTTPQuerySettings)
        return render_template(
            "query.html",
            query_template=json.dumps(schema.generate_template(), indent=4),
        )
    if http_request.method == "POST":
        body = parse_request_body(http_request)
        dataset_name = get_dataset_name(dataset)
        _trace_transaction(dataset_name)
        _set_snql_api_error_tags(body, http_request.referrer)
        return dataset_query(dataset_name, body, timer)
    raise AssertionError("unexpected fallthrough")


@application.route("/<dataset:dataset>/mql", methods=["GET", "POST"])
@util.time_request("query", {"mql": "true"})
def mql_dataset_query_view(*, dataset: Dataset, timer: Timer) -> Response | str:
    if http_request.method == "POST":
        dataset_name = get_dataset_name(dataset)
        body = parse_request_body(http_request)
        _trace_transaction(dataset_name)
        return dataset_query(dataset_name, body, timer, is_mql=True)
    raise AssertionError("unexpected fallthrough")


@application.route("/<storage:storage>", methods=["DELETE"])
@util.time_request("delete_query")
def storage_delete(*, storage: WritableTableStorage, timer: Timer) -> Response | str:
    if http_request.method == "DELETE":
        body = parse_request_body(http_request)

        try:
            schema = RequestSchema.build(HTTPQuerySettings, is_delete=True)
            request_parts = schema.validate(body)
            payload = bulk_delete_from_storage(
                storage,
                request_parts.query["query"]["columns"],
                request_parts.attribution_info,
            )
        except (
            InvalidJsonRequestException,
            DeletesNotEnabledError,
            InvalidQueryException,
            TooManyDeleteRowsException,
        ) as error:
            details = {
                "type": "invalid_query",
                "message": str(error),
            }
            return make_response(
                jsonify({"error": details}),
                400,
            )
        except TooManyOngoingMutationsError as e:
            details = {
                "type": "too_many_ongoing_mutations",
                "message": str(e),
            }
            return make_response(
                jsonify({"error": details}),
                503,
            )
        except Exception as error:
            logger.warning("Failed query", exc_info=error)
            details = details = {
                "type": "unknown",
                "message": str(error),
            }
            return make_response(jsonify({"error": details}), 500)

        # i put the result inside "data" bc thats how sentry utils/snuba.py expects the result
        return Response(dump_payload({"data": payload}), 200, {"Content-Type": "application/json"})

    raise AssertionError("unexpected fallthrough")


def _hex_encode_if_bytes(value: Any) -> Any:
    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return "RAW_BYTESTRING__" + value.hex()

    return value


def _sanitize_payload_in_place(value: Any) -> Any:
    """
    Recursively replace any ``bytes`` with a string (valid UTF-8 is decoded,
    invalid bytes become a ``RAW_BYTESTRING__<hex>`` marker), mutating containers
    in place so the payload is never deep-copied.
    """
    if isinstance(value, dict):
        for k in list(value.keys()):
            v = value[k]
            new_v = _sanitize_payload_in_place(v)
            if new_v is not v:
                value[k] = new_v
            if isinstance(k, bytes):
                value[_hex_encode_if_bytes(k)] = value.pop(k)
        return value
    if isinstance(value, list):
        for i, item in enumerate(value):
            new_item = _sanitize_payload_in_place(item)
            if new_item is not item:
                value[i] = new_item
        return value
    return _hex_encode_if_bytes(value)


def dump_payload(payload: MutableMapping[str, Any]) -> str:
    try:
        return json.dumps(payload, default=str)
    except UnicodeDecodeError:
        # Hex-encode any undecodable bytes so one bad string can't break the
        # whole payload. Done in place rather than against a deep copy: the
        # payload is owned by the response here and isn't read again.
        _sanitize_payload_in_place(payload)
        return json.dumps(payload, default=str)


@with_span()
def dataset_query(
    dataset_name: str, body: dict[str, Any], timer: Timer, is_mql: bool = False
) -> Response:
    assert http_request.method == "POST"
    referrer = http_request.referrer or "<unknown>"  # mypy

    try:
        request, result = parse_and_run_query(body, timer, is_mql, dataset_name, referrer)
        assert result.extra["stats"]
    except InvalidQueryException as exception:
        details: Mapping[str, Any]
        details = {
            "type": "invalid_query",
            "message": str(exception),
        }
        return Response(
            json.dumps(
                {"error": details},
            ),
            400,
            {"Content-Type": "application/json"},
        )
    except QueryException as exception:
        status = 500
        cause = exception.__cause__
        if isinstance(cause, (RateLimitExceeded, AllocationPolicyViolations)):
            status = 429
            details = {
                "type": "rate-limited",
                "message": str(cause),
            }
        elif isinstance(cause, ClickhouseError):
            status = get_http_status_for_clickhouse_error(cause)
            details = {
                "type": "clickhouse",
                "message": str(cause),
                "code": cause.code,
            }
        elif isinstance(cause, QueryTooLongException):
            status = 400
            details = {"type": "query-too-long", "message": str(cause)}
        elif isinstance(cause, Exception):
            details = {
                "type": "unknown",
                "message": str(cause),
            }
        else:
            raise  # exception should have been chained

        return Response(
            json.dumps(
                {
                    "error": details,
                    "timing": timer.for_json(),
                    "quota_allowance": getattr(cause, "quota_allowance", {}),
                    **exception.extra,
                }
            ),
            status,
            {"Content-Type": "application/json"},
        )
    except QueryPlanException as exception:
        if isinstance(exception, StorageNotAvailable):
            status = 400
            details = {
                "type": "storage-not-available",
                "message": str(exception.message),
            }
        else:
            raise  # exception should have been chained
        return Response(
            json.dumps({"error": details, "timing": timer.for_json()}),
            status,
            {"Content-Type": "application/json"},
        )
    payload: MutableMapping[str, Any] = {
        **result.result,
        "timing": timer.for_json(),
        "quota_allowance": result.quota_allowance,
    }

    if settings.STATS_IN_RESPONSE or request.query_settings.get_debug():
        payload.update(result.extra)

    return Response(dump_payload(payload), 200, {"Content-Type": "application/json"})


@application.errorhandler(InvalidSubscriptionError)
def handle_subscription_error(exception: InvalidSubscriptionError) -> Response:
    data = {"error": {"type": "subscription", "message": str(exception)}}
    return Response(
        json.dumps(data, indent=4),
        400,
        {"Content-Type": "application/json"},
    )


@application.route("/<dataset:dataset>/<entity:entity>/subscriptions", methods=["POST"])
@util.time_request("subscription")
def create_subscription(*, dataset: Dataset, timer: Timer, entity: Entity) -> RespTuple:
    if entity not in dataset.get_all_entities():
        raise InvalidSubscriptionError("Invalid subscription dataset and entity combination")
    entity_key = get_entity_name(entity)
    subscription = SubscriptionDataCodec(entity_key).decode(http_request.data)
    identifier = SubscriptionCreator(dataset, entity_key).create(subscription, timer)

    metrics.increment("subscription_created", tags={"entity": entity_key.value})
    return (
        json.dumps({"subscription_id": str(identifier)}),
        202,
        {"Content-Type": "application/json"},
    )


@application.route(
    "/<dataset:dataset>/<entity:entity>/subscriptions/<int:partition>/<key>",
    methods=["DELETE"],
)
def delete_subscription(*, dataset: Dataset, partition: int, key: str, entity: Entity) -> RespTuple:
    if entity not in dataset.get_all_entities():
        raise InvalidSubscriptionError("Invalid subscription dataset and entity combination")
    entity_key = get_entity_name(entity)
    SubscriptionDeleter(entity_key, PartitionId(partition)).delete(UUID(key))
    metrics.increment("subscription_deleted", tags={"entity": entity_key.value})

    return "ok", 202, {"Content-Type": "text/plain"}


if application.debug or application.testing:
    # These should only be used for testing/debugging. Note that the database name
    # is checked to avoid scary production mishaps.

    from snuba.datasets.entity import Entity as EntityType
    from snuba.web.converters import EntityConverter

    application.url_map.converters["entity"] = EntityConverter

    def _write_to_entity(
        *,
        entity: EntityType,
    ) -> RespTuple:
        from snuba.processor import InsertBatch

        rows: MutableSequence[WriterTableRow] = []
        offset_base = int(round(time.time() * 1000))
        writable_storage = entity.get_writable_storage()
        assert writable_storage is not None
        table_writer = writable_storage.get_table_writer()

        if http_request.files:
            messages = [file.read() for _, file in http_request.files.items()]
        else:
            messages = json.loads(http_request.data)

        for index, message in enumerate(messages):
            offset = offset_base + index
            processed_message = (
                table_writer.get_stream_loader()
                .get_processor()
                .process_message(
                    message,
                    KafkaMessageMetadata(offset=offset, partition=0, timestamp=datetime.utcnow()),
                )
            )
            if processed_message:
                assert isinstance(processed_message, InsertBatch)
                rows.extend(processed_message.rows)

        BatchWriterEncoderWrapper(
            table_writer.get_batch_writer(metrics),
            JSONRowEncoder(),
        ).write(rows)

        return ("ok", 200, {"Content-Type": "text/plain"})

    @application.route("/tests/entities/<entity:entity>/insert", methods=["POST"])
    def write_json_to_entity(*, entity: EntityType) -> RespTuple:
        return _write_to_entity(
            entity=entity,
        )

    @application.route("/tests/entities/<entity:entity>/insert_bytes", methods=["POST"])
    def write_bytes_to_entity(*, entity: EntityType) -> RespTuple:
        return _write_to_entity(
            entity=entity,
        )

    @application.route("/tests/<entity:entity>/eventstream", methods=["POST"])
    def eventstream(*, entity: Entity) -> RespTuple:
        record = json.loads(http_request.data)
        version = record[0]
        if version != 2:
            raise RuntimeError(f"Unsupported protocol version: {record}")

        message: Message[KafkaPayload] = Message(
            BrokerValue(
                KafkaPayload(None, http_request.data, []),
                Partition(Topic("topic"), 0),
                0,
                datetime.now(),
            )
        )

        type_ = record[1]

        storage = entity.get_writable_storage()
        assert storage is not None
        should_validate_schema = True

        try:
            if type_ == "insert":
                from snuba.consumers.consumer import build_batch_writer, process_message
                from snuba.consumers.strategy_factory import (
                    KafkaConsumerStrategyFactory,
                )

                table_writer = storage.get_table_writer()
                stream_loader = table_writer.get_stream_loader()

                def commit(offsets: Mapping[Partition, int], force: bool = False) -> None:
                    pass

                strategy = KafkaConsumerStrategyFactory(
                    stream_loader.get_pre_filter(),
                    functools.partial(
                        process_message,
                        stream_loader.get_processor(),
                        "consumer_grouup",
                        stream_loader.get_default_topic_spec().topic,
                        should_validate_schema,
                    ),
                    build_batch_writer(table_writer, metrics=metrics),
                    max_batch_size=1,
                    max_batch_time=1.0,
                    processes=None,
                    input_block_size=None,
                    output_block_size=None,
                    max_insert_batch_size=None,
                    max_insert_batch_time=None,
                    metrics_tags={},
                ).create_with_partitions(commit, {})
                strategy.submit(message)
                strategy.close()
                strategy.join()
            else:
                from snuba.replacer import ReplacerWorker

                worker = ReplacerWorker(storage, "consumer_group", metrics=metrics)
                processed = worker.process_message(message)
                if processed is not None:
                    batch = [processed]
                    worker.flush_batch(batch)
        except Exception as e:
            # TODO: This is a temporary workaround so that we return a more useful error when
            # attempting to write to a dataset where the migration hasn't been run. This should be
            # no longer necessary once we have more advanced dataset management in place.
            raise InternalServerError(str(e), original_exception=e) from e

        return ("ok", 200, {"Content-Type": "text/plain"})

    @application.route("/tests/<dataset:dataset>/drop", methods=["POST"])
    def drop(*, dataset: Dataset) -> RespTuple:
        if not _test_resets_allowed():
            return _TEST_RESETS_FORBIDDEN

        truncate_dataset(dataset)
        for redis_client in all_redis_clients():
            redis_client.flushdb()

        return ("ok", 200, {"Content-Type": "text/plain"})

    @application.route("/tests/reset", methods=["POST"])
    def reset() -> RespTuple:
        """Reset several datasets in one request: {"datasets": ["events", ...]}."""
        if not _test_resets_allowed():
            return _TEST_RESETS_FORBIDDEN

        try:
            body = json.loads(http_request.get_data())
        except ValueError:
            body = None
        names = body.get("datasets") if isinstance(body, dict) else None
        if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
            return (
                'Expected a JSON body like {"datasets": ["events"]}',
                400,
                {"Content-Type": "text/plain"},
            )

        truncated = reset_datasets([get_dataset(name) for name in names])
        return (json.dumps({"truncated": truncated}), 200, {"Content-Type": "application/json"})

    @application.route("/tests/error")
    def error() -> RespTuple:
        1 / 0  # noqa: B018 intentionally raises ZeroDivisionError to exercise the error path
        # unreachable. A valid response is added for mypy
        return ("error", 500, {"Content-Type": "text/plain"})
