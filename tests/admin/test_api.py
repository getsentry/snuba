from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest import mock

import pytest
import simplejson as json
from flask.testing import FlaskClient
from sentry_protos.snuba.v1.endpoint_time_series_pb2 import (
    TimeSeriesRequest,
    TimeSeriesResponse,
)

from snuba import settings
from snuba.admin.audit_log.action import AuditLogAction
from snuba.admin.auth import USER_HEADER_KEY
from snuba.admin.auth_roles import DEFAULT_ROLES, ROLES
from snuba.admin.clickhouse.predefined_querylog_queries import QuerylogQuery
from snuba.admin.user import AdminUser
from snuba.datasets.factory import get_enabled_dataset_names
from snuba.datasets.schemas.tables import TableSchema
from snuba.datasets.storages.factory import get_storage
from snuba.datasets.storages.storage_key import StorageKey
from snuba.web.rpc import RPCEndpoint

BASE_TIME = datetime.utcnow().replace(
    hour=8, minute=0, second=0, microsecond=0, tzinfo=UTC
) - timedelta(hours=24)


@pytest.fixture
def admin_api() -> FlaskClient:
    from snuba.admin.views import application

    return application.test_client()


@pytest.fixture(scope="session")
def rpc_test_setup() -> tuple[type[Any], type[RPCEndpoint[Any, TimeSeriesResponse]]]:
    class TestRPC(RPCEndpoint[TimeSeriesRequest, TimeSeriesResponse]):
        @classmethod
        def version(cls) -> str:
            return "v1"

        @classmethod
        def request_class(cls) -> type[TimeSeriesRequest]:
            return TimeSeriesRequest

        @classmethod
        def response_class(cls) -> type[TimeSeriesResponse]:
            return TimeSeriesResponse

        def _execute(self, in_msg: TimeSeriesRequest) -> TimeSeriesResponse:
            return TimeSeriesResponse()

    return TimeSeriesRequest, TestRPC


@pytest.mark.redis_db
def get_node_for_table(admin_api: FlaskClient, storage_name: str) -> tuple[str, str, int]:
    response = admin_api.get("/clickhouse_nodes")
    assert response.status_code == 200, response
    nodes = json.loads(response.data)
    for node in nodes:
        if node["storage_name"] == storage_name:
            table = node["local_table_name"]
            host = node["local_nodes"][0]["host"]
            port = node["local_nodes"][0]["port"]
            return str(table), str(host), int(port)

    raise Exception(f"{storage_name} does not have a local node")


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_clickhouse_nodes_include_storage_set(admin_api: FlaskClient) -> None:
    response = admin_api.get("/clickhouse_nodes")
    assert response.status_code == 200, response
    storage_sets = {node["storage_name"]: node["storage_set"] for node in json.loads(response.data)}
    assert storage_sets["errors"] == "events"
    assert storage_sets["outcomes_raw"] == storage_sets["outcomes_hourly"] == "outcomes"


@pytest.mark.redis_db
def test_admin_regions(admin_api: FlaskClient) -> None:
    with (
        mock.patch("snuba.settings.ADMIN_REGIONS", ["us", "de"]),
        mock.patch("snuba.settings.ADMIN_MAIN_REGION", "us"),
    ):
        response = admin_api.get("/admin_regions")

    assert response.status_code == 200
    assert json.loads(response.data) == [
        {"name": "us", "url": "https://snuba-admin.getsentry.net/", "is_main": True},
        {
            "name": "de",
            "url": "https://snuba-admin.de.getsentry.net/",
            "is_main": False,
        },
    ]


@pytest.mark.redis_db
@pytest.mark.events_db
def test_system_query(admin_api: FlaskClient) -> None:
    _, host, port = get_node_for_table(admin_api, "errors")
    response = admin_api.post(
        "/run_clickhouse_system_query",
        headers={"Content-Type": "application/json"},
        data=json.dumps(
            {
                "host": host,
                "port": port,
                "storage": "errors_ro",
                # Other pytest-xdist workers' databases share the server.
                "sql": f"""
                    SELECT count(), is_currently_executing
                    FROM system.replication_queue
                    WHERE database = '{settings.CLUSTERS[0]["database"]}'
                    GROUP BY is_currently_executing
                """,
            }
        ),
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["column_names"] == ["count()", "is_currently_executing"]
    assert data["rows"] == []


@pytest.mark.redis_db
def test_run_copy_table_query_invalid_node_returns_400(admin_api: FlaskClient) -> None:
    """
    Regression for EAP-488 follow-up: the clusterless connection helper now
    raises InvalidNodeError for an attacker-supplied host, and the endpoint
    must surface that as a 400 (like /run_clickhouse_system_query) rather
    than letting it bubble into a 500.
    """
    from snuba.admin.clickhouse.common import InvalidNodeError

    with mock.patch(
        "snuba.admin.views.copy_tables",
        side_effect=InvalidNodeError("host attacker.example.com not in cluster"),
    ):
        response = admin_api.post(
            "/run_copy_table_query",
            headers={"Content-Type": "application/json"},
            data=json.dumps(
                {
                    "storage": "errors",
                    "source_host": "attacker.example.com",
                }
            ),
        )
    assert response.status_code == 400
    data = json.loads(response.data)
    assert data["error"]["type"] == "request"
    assert "attacker.example.com" in data["error"]["message"]


@pytest.mark.redis_db
def test_run_copy_table_query_dry_run_without_sudo(admin_api: FlaskClient) -> None:
    dry_run_resp = {
        "source_host": "127.0.0.1",
        "tables": "errors_local",
        "cluster_name": "no cluster",
        "dry_run": True,
    }
    with (
        mock.patch(
            "snuba.admin.auth.DEFAULT_ROLES",
            [ROLES["ProductTools"]],
        ),
        mock.patch(
            "snuba.admin.views.copy_tables",
            return_value=dry_run_resp,
        ) as copy_tables,
    ):
        response = admin_api.post(
            "/run_copy_table_query",
            headers={"Content-Type": "application/json"},
            data=json.dumps(
                {
                    "storage": "errors",
                    "source_host": "127.0.0.1",
                    "dry_run": True,
                }
            ),
        )
    assert response.status_code == 200
    assert json.loads(response.data) == dry_run_resp
    copy_tables.assert_called_once()


@pytest.mark.redis_db
def test_run_copy_table_query_without_sudo_returns_400(admin_api: FlaskClient) -> None:
    with (
        mock.patch(
            "snuba.admin.auth.DEFAULT_ROLES",
            [ROLES["ProductTools"]],
        ),
        mock.patch("snuba.admin.views.copy_tables") as copy_tables,
    ):
        response = admin_api.post(
            "/run_copy_table_query",
            headers={"Content-Type": "application/json"},
            data=json.dumps(
                {
                    "storage": "errors",
                    "source_host": "127.0.0.1",
                    "dry_run": False,
                }
            ),
        )
    assert response.status_code == 400
    assert json.loads(response.data) == {"error": "Cannot sudo"}
    copy_tables.assert_not_called()


@pytest.mark.redis_db
def test_predefined_system_queries(admin_api: FlaskClient) -> None:
    response = admin_api.get(
        "/clickhouse_queries",
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data) > 1
    assert data[0]["description"] == "Currently executing merges"
    assert data[0]["name"] == "CurrentMerges"


@pytest.mark.redis_db
@pytest.mark.events_db
def test_system_query_on_data_table_says_why(admin_api: FlaskClient) -> None:
    _, host, port = get_node_for_table(admin_api, "errors")
    response = admin_api.post(
        "/run_clickhouse_system_query",
        headers={"Content-Type": "application/json"},
        data=json.dumps(
            {
                "host": host,
                "port": port,
                "storage": "errors_ro",
                "sql": "SELECT count() FROM errors_local",
            }
        ),
    )
    assert response.status_code == 400
    error = json.loads(response.data)["error"]
    assert "errors_local" in error
    assert "ClickHouse Tracing" in error


@pytest.mark.redis_db
@pytest.mark.events_db
def test_sudo_system_query(admin_api: FlaskClient) -> None:
    _, host, port = get_node_for_table(admin_api, "errors")
    response = admin_api.post(
        "/run_clickhouse_system_query",
        headers={"Content-Type": "application/json", USER_HEADER_KEY: "test"},
        data=json.dumps(
            {
                "host": host,
                "port": port,
                "storage": "errors_ro",
                "sql": "SYSTEM START MERGES",
                "sudo": True,
            }
        ),
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["column_names"] == []
    assert data["rows"] == []


@pytest.mark.redis_db
def test_sudo_system_query_rejects_long_revert_after(admin_api: FlaskClient) -> None:
    response = admin_api.post(
        "/run_clickhouse_system_query",
        headers={"Content-Type": "application/json", USER_HEADER_KEY: "test"},
        data=json.dumps(
            {
                "host": "localhost",
                "port": 8123,
                "storage": "errors_ro",
                "sql": "SYSTEM STOP MERGES",
                "sudo": True,
                "revert_after": "x" * 65,
            }
        ),
    )
    assert response.status_code == 400
    assert "revert_after" in json.loads(response.data)["error"]


@pytest.mark.redis_db
@pytest.mark.events_db
def test_query_trace(admin_api: FlaskClient) -> None:
    table, _, _ = get_node_for_table(admin_api, "errors_ro")
    response = admin_api.post(
        "/clickhouse_trace_query",
        headers={"Content-Type": "application/json"},
        data=json.dumps({"storage": "errors_ro", "sql": f"SELECT count() FROM {table}"}),
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert "<Debug> executeQuery" in data["trace_output"]
    assert "summarized_trace_output" in data
    assert "profile_events_results" in data


@pytest.mark.redis_db
@pytest.mark.events_db
def test_query_trace_bad_query(admin_api: FlaskClient) -> None:
    table, _, _ = get_node_for_table(admin_api, "errors_ro")
    response = admin_api.post(
        "/clickhouse_trace_query",
        headers={"Content-Type": "application/json"},
        data=json.dumps({"storage": "errors_ro", "sql": f"SELECT count(asdasds) FROM {table}"}),
    )
    assert response.status_code == 400
    data = json.loads(response.data)
    # error message is different in CH versions 23.8 and 24.3
    assert (
        "Exception: Unknown expression or function identifier" in data["error"]["message"]
        or "Exception: Missing columns" in data["error"]["message"]
    )
    assert data["error"]["type"] == "clickhouse"


@pytest.mark.redis_db
@pytest.mark.events_db
def test_query_trace_invalid_query(admin_api: FlaskClient) -> None:
    table, _, _ = get_node_for_table(admin_api, "errors_ro")
    response = admin_api.post(
        "/clickhouse_trace_query",
        headers={"Content-Type": "application/json"},
        data=json.dumps({"storage": "errors_ro", "sql": f"SELECT count() FROM {table};"}),
    )
    assert response.status_code == 400
    data = json.loads(response.data)
    assert "; is not allowed in the query" in data["error"]["message"]
    assert data["error"]["type"] == "validation"


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_querylog_query(admin_api: FlaskClient) -> None:
    table, _, _ = get_node_for_table(admin_api, "querylog")
    response = admin_api.post(
        "/clickhouse_querylog_query",
        headers={"Content-Type": "application/json", USER_HEADER_KEY: "test"},
        data=json.dumps({"sql": f"SELECT count() FROM {table}"}),
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert "column_names" in data and data["column_names"] == ["count()"]


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_querylog_invalid_query(admin_api: FlaskClient) -> None:
    table, _, _ = get_node_for_table(admin_api, "errors_ro")
    response = admin_api.post(
        "/clickhouse_querylog_query",
        headers={"Content-Type": "application/json", USER_HEADER_KEY: "test"},
        data=json.dumps({"sql": f"SELECT count() FROM {table}"}),
    )
    assert response.status_code == 400
    data = json.loads(response.data)
    assert "error" in data and data["error"]["message"].startswith("Invalid FROM")


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_querylog_describe(admin_api: FlaskClient) -> None:
    response = admin_api.get("/clickhouse_querylog_schema")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert "column_names" in data and "rows" in data


@pytest.mark.redis_db
def test_predefined_querylog_queries(admin_api: FlaskClient) -> None:
    response = admin_api.get(
        "/querylog_queries",
        headers={"Content-Type": "application/json"},
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert len(data) > 1
    assert data[0]["description"] == "Find a query by its ID"
    assert data[0]["name"] == "QueryByID"


@pytest.mark.redis_db
def test_predefined_querylog_queries_read_the_querylog_table(
    admin_api: FlaskClient,
) -> None:
    # The querylog table is querylog_local on a single node and querylog_dist
    # on a distributed cluster. The predefined queries must read whichever one
    # this deployment has.
    schema = get_storage(StorageKey.QUERYLOG).get_schema()
    assert isinstance(schema, TableSchema)
    table = schema.get_table_name()

    response = admin_api.get("/querylog_queries")
    assert response.status_code == 200
    for query in json.loads(response.data):
        from_tables = set(re.findall(r"\bFROM\s+(\w+)", query["sql"], re.IGNORECASE))
        assert from_tables == {table}, query["name"]


# A value for each {{input}} in the predefined querylog queries, so a test can
# fill them in the way a person does in the admin UI.
_QUERYLOG_INPUTS = {
    "UUID": "00000000-0000-0000-0000-000000000000",
    "fields": "request_id",
    "referrer": "test_referrer",
    "dataset": "events",
    "org": "1",
    "org_id": "1",
    "n": "10",
    "duration": "3600",
    "delta_t": "3600",
    "from": "now() - 3600",
    "to": "now()",
    "t0": "now() - 7200",
    "t1": "now() - 3600",
    "time": "2026-01-01 00:00:00",
    "start_timestamp": "2026-01-01 00:00:00",
    "end_timestamp": "2026-01-02 00:00:00",
    "after_duration_start": "2026-01-01 00:00:00",
    "after_duration_end": "2026-01-02 00:00:00",
    "before_duartion_start": "2025-12-31 00:00:00",
    "before_duartion_end": "2026-01-01 00:00:00",
    "after_scanned_duration_start": "2026-01-01 00:00:00",
    "after_scanned_duration_end": "2026-01-02 00:00:00",
    "before_scanned_duration_start": "2025-12-31 00:00:00",
    "before_scanned_duration_end": "2026-01-01 00:00:00",
}


def _fill_querylog_inputs(sql: str) -> str:
    def value(match: re.Match[str]) -> str:
        name = match.group(1)
        assert name in _QUERYLOG_INPUTS, f"Add a test value for {{{{{name}}}}}"
        return _QUERYLOG_INPUTS[name]

    return re.sub(r"\{\{(\w+)\}\}", value, sql)


@pytest.mark.parametrize(
    "query",
    [pytest.param(query, id=query.config_key()) for query in QuerylogQuery.all_classes()],
)
@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_predefined_querylog_query_runs(admin_api: FlaskClient, query: type[QuerylogQuery]) -> None:
    # to_json() is what /querylog_queries serves to the admin UI.
    result = admin_api.post(
        "/clickhouse_querylog_query",
        headers={"Content-Type": "application/json", USER_HEADER_KEY: "test"},
        data=json.dumps({"sql": _fill_querylog_inputs(query.to_json()["sql"])}),
    )
    assert result.status_code == 200, result.get_data(as_text=True)[:200]


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_clickhouse_clusters(admin_api: FlaskClient) -> None:
    response = admin_api.get("/clickhouse_clusters")
    assert response.status_code == 200
    data = json.loads(response.data)

    assert data
    assert len({cluster["cluster_name"] for cluster in data}) == len(data)
    for cluster in data:
        assert set(cluster) == {
            "cluster_name",
            "versions",
            "storage_sets",
            "tables",
            "versions_error",
            "tables_error",
        }
        assert cluster["versions_error"] is None, cluster["versions_error"]
        assert cluster["tables_error"] is None, cluster["tables_error"]
        # The version of the ClickHouse the tests run against, e.g. 25.8.16.10001
        assert cluster["versions"]
        assert cluster["versions"] == sorted(set(cluster["versions"]))
        assert cluster["tables"] == sorted(set(cluster["tables"]))


@pytest.mark.redis_db
def test_clickhouse_clusters_reports_unreachable_cluster(admin_api: FlaskClient) -> None:
    with mock.patch(
        "snuba.admin.clickhouse.clusters.get_ro_cluster_node_connection",
        side_effect=Exception("Connection refused"),
    ):
        response = admin_api.get("/clickhouse_clusters")

    assert response.status_code == 200
    data = json.loads(response.data)
    assert data
    for cluster in data:
        assert set(cluster) == {
            "cluster_name",
            "versions",
            "storage_sets",
            "tables",
            "versions_error",
            "tables_error",
        }
        assert cluster["versions"] == []
        assert cluster["tables"] == []
        assert cluster["versions_error"] == "Connection refused"
        assert cluster["tables_error"] == "Connection refused"


@pytest.mark.redis_db
def test_get_snuba_datasets(admin_api: FlaskClient) -> None:
    response = admin_api.get("/snuba_datasets")
    assert response.status_code == 200
    data = json.loads(response.data)
    assert set(data) == set(get_enabled_dataset_names())


@pytest.mark.redis_db
def test_snuba_debug_invalid_query(admin_api: FlaskClient) -> None:
    response = admin_api.post(
        "/snuba_debug", data=json.dumps({"dataset": "transactions", "query": ""})
    )
    assert response.status_code == 400
    data = json.loads(response.data)
    assert data["error"]["message"] == "Rule 'query_exp' didn't match at '' (line 1, column 1)."


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_snuba_debug_valid_query(admin_api: FlaskClient) -> None:
    snql_query = """
    MATCH (functions)
    SELECT worst
    WHERE project_id IN tuple(100)
    AND timestamp >= toDateTime('2022-01-01 00:00:00')
    AND timestamp < toDateTime('2022-02-01 00:00:00')
    """
    response = admin_api.post(
        "/snuba_debug", data=json.dumps({"dataset": "functions", "query": snql_query})
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["sql"] != ""
    assert "timing" in data


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_snuba_debug_explain_query(admin_api: FlaskClient) -> None:
    snql_query = """
    MATCH (functions)
    SELECT worst
    WHERE project_id IN tuple(100)
    AND timestamp >= toDateTime('2022-01-01 00:00:00')
    AND timestamp < toDateTime('2022-02-01 00:00:00')
    """
    response = admin_api.post(
        "/snuba_debug", data=json.dumps({"dataset": "functions", "query": snql_query})
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert data["sql"] != ""
    assert len(data["explain"]["steps"]) > 0
    assert data["explain"]["original_ast"].startswith("SELECT")

    expected_steps = [
        {
            "category": "storage_planning",
            "name": "mappers",
            "type": "query_transform",
        },
        {
            "category": "snql_parsing",
            "name": "_parse_datetime_literals",
            "type": "query_transform",
        },
    ]

    for e in expected_steps:
        assert any(
            step["category"] == e["category"]
            and step["name"] == e["name"]
            and step["type"] == e["type"]
            and step["data"]["original"] != ""
            and step["data"]["transformed"] != ""
            and len(step["data"]["diff"]) > 0
            for step in data["explain"]["steps"]
        )


@pytest.mark.redis_db
def test_prod_snql_query_invalid_dataset(admin_api: FlaskClient) -> None:
    response = admin_api.post(
        "/production_snql_query", data=json.dumps({"dataset": "", "query": ""})
    )
    assert response.status_code == 404
    data = json.loads(response.data)
    assert data["error"]["message"] == "dataset '' does not exist"


@pytest.mark.redis_db
def test_prod_snql_query_invalid_query(admin_api: FlaskClient) -> None:
    response = admin_api.post(
        "/production_snql_query", data=json.dumps({"dataset": "functions", "query": ""})
    )
    assert response.status_code == 400
    data = json.loads(response.data)
    assert data["error"]["message"] == "Rule 'query_exp' didn't match at '' (line 1, column 1)."


@pytest.mark.redis_db
@pytest.mark.events_db
def test_prod_snql_query_valid_query(admin_api: FlaskClient) -> None:
    snql_query = """
    MATCH (events)
    SELECT title
    WHERE project_id = 1
    AND timestamp >= toDateTime('2023-01-01 00:00:00')
    AND timestamp < toDateTime('2023-02-01 00:00:00')
    """
    response = admin_api.post(
        "/production_snql_query",
        data=json.dumps({"dataset": "events", "query": snql_query}),
        headers={"Referer": "https://snuba-admin.getsentry.net/"},
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert "data" in data


@pytest.mark.redis_db
@pytest.mark.events_db
def test_prod_snql_query_multiple_allowed_projects(admin_api: FlaskClient) -> None:
    snql_query = """
    MATCH (transactions)
    SELECT title
    WHERE project_id IN array(1, 11276)
    AND finish_ts >= toDateTime('2023-01-01 00:00:00')
    AND finish_ts < toDateTime('2023-02-01 00:00:00')
    """
    response = admin_api.post(
        "/production_snql_query",
        data=json.dumps({"dataset": "transactions", "query": snql_query}),
        headers={"Referer": "https://snuba-admin.getsentry.net/"},
    )
    assert response.status_code == 200
    data = json.loads(response.data)
    assert "data" in data


@pytest.mark.redis_db
@pytest.mark.events_db
def test_prod_snql_query_invalid_project_query(admin_api: FlaskClient) -> None:
    snql_query = """
    MATCH (events)
    SELECT title
    WHERE project_id = 2
    AND timestamp >= toDateTime('2023-01-01 00:00:00')
    AND timestamp < toDateTime('2023-02-01 00:00:00')
    """
    response = admin_api.post(
        "/production_snql_query",
        data=json.dumps({"dataset": "events", "query": snql_query}),
    )
    assert response.status_code == 400
    data = json.loads(response.data)
    assert data["error"]["message"] == "Cannot access the following project ids: {2}"


@pytest.mark.redis_db
@pytest.mark.clickhouse_db
def test_execute_rpc_endpoint_success(
    admin_api: FlaskClient,
    rpc_test_setup: tuple[type[Any], type[RPCEndpoint[Any, TimeSeriesResponse]]],
) -> None:
    MyRequest, TestRPC = rpc_test_setup

    start_time = BASE_TIME - timedelta(minutes=30)
    end_time = BASE_TIME + timedelta(hours=24)

    payload = json.dumps(
        {
            "meta": {
                "organization_id": 123,
                "project_ids": [1],
                "start_timestamp": start_time.isoformat(),
                "end_timestamp": end_time.isoformat(),
                "trace_item_type": 1,
                "referrer": "test_referrer",
                "request_id": "test_request_id",
            },
        }
    )

    response = admin_api.post(
        "/rpc_execute/TestRPC/v1",
        data=payload,
        content_type="application/json",
    )

    assert response.status_code == 200
    response_data = json.loads(response.data)
    assert response_data == {}


@pytest.mark.redis_db
def test_execute_rpc_endpoint_unknown_endpoint(admin_api: FlaskClient) -> None:
    payload = json.dumps(
        {
            "message": "test_execute_rpc_endpoint_unknown_endpoint",
            "meta": {
                "organization_id": 123,
                "project_ids": [1],
            },
        }
    )

    response = admin_api.post(
        "/rpc_execute/UnknownRPC/v1",
        data=payload,
        content_type="application/json",
    )
    assert response.status_code == 404
    assert json.loads(response.data) == {"error": "Unknown endpoint: UnknownRPC or version: v1"}


@pytest.mark.redis_db
def test_execute_rpc_endpoint_invalid_payload(
    admin_api: FlaskClient,
    rpc_test_setup: tuple[type[Any], type[RPCEndpoint[Any, TimeSeriesResponse]]],
) -> None:
    MyRequest, TestRPC = rpc_test_setup

    invalid_payload = json.dumps({"invalid": "data"})
    response = admin_api.post(
        "/rpc_execute/TestRPC/v1",
        data=invalid_payload,
        content_type="application/json",
    )
    assert response.status_code == 400
    assert "error" in json.loads(response.data)


@pytest.mark.redis_db
def test_execute_rpc_endpoint_org_id_not_allowed(
    admin_api: FlaskClient,
    rpc_test_setup: tuple[type[Any], type[RPCEndpoint[Any, TimeSeriesResponse]]],
) -> None:
    MyRequest, TestRPC = rpc_test_setup

    payload = json.dumps(
        {
            "meta": {
                "organization_id": 999999,
                "project_ids": [1],
            },
        }
    )

    response = admin_api.post(
        "/rpc_execute/TestRPC/v1",
        data=payload,
        content_type="application/json",
    )

    assert response.status_code == 400
    response_data = json.loads(response.data)
    assert "error" in response_data
    assert "Organization ID 999999 is not allowed" in response_data["error"]


@pytest.mark.redis_db
def test_list_rpc_endpoints(admin_api: FlaskClient) -> None:
    response = admin_api.get("/rpc_endpoints")
    assert response.status_code == 200

    endpoint_names = json.loads(response.data)
    assert isinstance(endpoint_names, list)
    assert len(endpoint_names) > 0

    for endpoint in endpoint_names:
        assert isinstance(endpoint, list)
        assert len(endpoint) == 2
        assert isinstance(endpoint[0], str)
        assert isinstance(endpoint[1], str)

    registered_endpoints = {tuple(name.split("__")) for name in RPCEndpoint.all_names()}
    response_endpoints = {tuple(endpoint) for endpoint in endpoint_names}
    assert response_endpoints == registered_endpoints


@pytest.mark.redis_db
def test_uncaught_exception_returns_json_500(admin_api: FlaskClient) -> None:
    # The /tools endpoint has no try/except; make its handler raise an
    # unexpected error and confirm the global handler repackages it as JSON.
    with mock.patch(
        "snuba.admin.views.get_user_allowed_tools",
        side_effect=RuntimeError("boom"),
    ):
        response = admin_api.get("/tools")

    assert response.status_code == 500
    assert response.headers["Content-Type"] == "application/json"
    assert json.loads(response.data) == {"error": {"type": "unknown", "message": "Internal error"}}


@pytest.mark.redis_db
def test_http_exception_passes_through(admin_api: FlaskClient) -> None:
    # The catch-all must not swallow werkzeug HTTPExceptions into a 500.
    response = admin_api.get("/this_route_does_not_exist")
    assert response.status_code == 404


@pytest.mark.redis_db
def test_get_job_types_lists_only_adhoc_allowed(admin_api: FlaskClient) -> None:
    response = admin_api.get("/job-types")
    assert response.status_code == 200
    job_types = json.loads(response.data)
    assert isinstance(job_types, list)
    # Read-only / idempotent jobs opt in and are runnable without a manifest.
    assert "ToyJob" in job_types
    # Destructive jobs stay gated behind a manifest entry.
    assert "DeleteEventsByTagKeyValue" not in job_types
    assert "ScrubIpFromEAPSpans" not in job_types


@pytest.mark.redis_db
def test_run_job_by_type_is_repeatable(admin_api: FlaskClient) -> None:
    job_ids = set()
    for _ in range(2):
        response = admin_api.post("/job-types/ToyJob/run")
        assert response.status_code == 200
        body = json.loads(response.data)
        assert body["status"] == "finished"
        assert body["job_id"].startswith("ToyJob_")
        job_ids.add(body["job_id"])
    # A fresh job id per run is what makes it repeatable.
    assert len(job_ids) == 2


@pytest.mark.redis_db
def test_run_job_by_type_reports_parameters_and_user(admin_api: FlaskClient) -> None:
    params = {"message": "hello", "nested": {"enabled": True}}
    user = AdminUser(email="operator@sentry.io", id="123", roles=DEFAULT_ROLES)
    with (
        mock.patch("snuba.admin.views.audit_log") as audit_log,
        mock.patch("snuba.admin.views.authorize_request", return_value=user),
    ):
        response = admin_api.post(
            "/job-types/ToyJob/run",
            data=json.dumps({"params": params}),
            headers={"Content-Type": "application/json"},
        )

    assert response.status_code == 200
    job_id = json.loads(response.data)["job_id"]
    audit_log.record.assert_called_once_with(
        "operator@sentry.io",
        AuditLogAction.RAN_MANUAL_JOB,
        {
            "job_id": job_id,
            "job_type": "ToyJob",
            "status": "finished",
            "adhoc": True,
            "params": json.dumps(params, sort_keys=True),
        },
        notify=True,
    )


@pytest.mark.redis_db
def test_failed_run_job_by_type_is_reported(admin_api: FlaskClient) -> None:
    params = {"fail": True}
    with mock.patch("snuba.admin.views.audit_log") as audit_log:
        response = admin_api.post(
            "/job-types/ToyJob/run",
            data=json.dumps({"params": params}),
            headers={"Content-Type": "application/json"},
        )

    assert response.status_code == 500
    job_id = json.loads(response.data)["job_id"]
    audit_log.record.assert_called_once_with(
        "unknown",
        AuditLogAction.RAN_MANUAL_JOB,
        {
            "job_id": job_id,
            "job_type": "ToyJob",
            "status": "failed",
            "adhoc": True,
            "params": json.dumps(params, sort_keys=True),
        },
        notify=True,
    )


@pytest.mark.redis_db
def test_execute_job_reports_parameters_and_user(admin_api: FlaskClient) -> None:
    user = AdminUser(email="operator@sentry.io", id="123", roles=DEFAULT_ROLES)
    with (
        mock.patch("snuba.admin.views.audit_log") as audit_log,
        mock.patch("snuba.admin.views.authorize_request", return_value=user),
    ):
        response = admin_api.post("/job-specs/abc1234")

    assert response.status_code == 200
    assert response.data.decode() == "finished"
    audit_log.record.assert_called_once_with(
        "operator@sentry.io",
        AuditLogAction.RAN_MANUAL_JOB,
        {
            "job_id": "abc1234",
            "job_type": "ToyJob",
            "status": "finished",
            "adhoc": False,
            "params": json.dumps({"p1": "value1"}, sort_keys=True),
        },
        notify=True,
    )


@pytest.mark.redis_db
def test_failed_execute_job_is_reported(admin_api: FlaskClient) -> None:
    with (
        mock.patch("snuba.admin.views.audit_log") as audit_log,
        mock.patch(
            "snuba.admin.views.run_job",
            side_effect=RuntimeError("failed as requested"),
        ),
    ):
        response = admin_api.post("/job-specs/abc1234")

    assert response.status_code == 500
    assert json.loads(response.data) == {"error": "failed as requested"}
    audit_log.record.assert_called_once_with(
        "unknown",
        AuditLogAction.RAN_MANUAL_JOB,
        {
            "job_id": "abc1234",
            "job_type": "ToyJob",
            "status": "failed",
            "adhoc": False,
            "params": json.dumps({"p1": "value1"}, sort_keys=True),
        },
        notify=True,
    )


@pytest.mark.redis_db
def test_execute_job_unknown_id_returns_404_without_notify(
    admin_api: FlaskClient,
) -> None:
    with mock.patch("snuba.admin.views.audit_log") as audit_log:
        response = admin_api.post("/job-specs/not-a-real-job")

    assert response.status_code == 404
    assert json.loads(response.data) == {"error": "Unknown job id 'not-a-real-job'"}
    audit_log.record.assert_not_called()


@pytest.mark.redis_db
def test_run_job_by_type_rejects_non_adhoc_job(admin_api: FlaskClient) -> None:
    response = admin_api.post("/job-types/DeleteEventsByTagKeyValue/run")
    assert response.status_code == 403
    assert "error" in json.loads(response.data)


@pytest.mark.redis_db
def test_run_job_by_type_unknown_type_returns_403(admin_api: FlaskClient) -> None:
    response = admin_api.post("/job-types/NotARealJob/run")
    assert response.status_code == 403
    assert "error" in json.loads(response.data)
