import ast
import contextlib
from collections.abc import Sequence
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from sentry_options.testing import override_options

from snuba import settings
from snuba.admin.auth_roles import ROLES, Role
from snuba.admin.clickhouse.common import (
    ADMIN_ALLOWED_HOSTS_OPTION,
    InvalidCustomQuery,
    InvalidNodeError,
)
from snuba.admin.clickhouse.system_queries import (
    UnauthorizedForSudo,
    is_valid_system_query,
    run_system_query_on_host_with_sql,
    validate_query,
)
from snuba.admin.user import AdminUser
from snuba.clickhouse.errors import ClickhouseError
from snuba.clusters.cluster import ClickhouseClientSettings, get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from snuba.state.sentry_options import SNUBA_OPTIONS_NAMESPACE


@pytest.mark.parametrize(
    "sql_query",
    [
        "SELECT * FROM system.clusters;",  # trailing semicolon
        "SELECT * FROM system.clusters",  # no trailing semicolon
        "select * from system.clusters;",  # lowercase
        "SELECT  *    FROM   \nsystem.clusters;",  # whitespace
        "SELECT cluster, is_local FROM system.clusters",  # select by col name
        "select sum(bytes) from system.parts group by table;",  # function in select clause
        "SELECT * FROM system.clusters WHERE cluster == 'my_cluster'",  # where clause
        "SELECT * FROM system.clusters WHERE toInt32(shard_num) == 1",  # where clause with fn
        "SELECT * FROM system.clusters LIMIT 100",  # limit
        "SELECT empty('str') FROM system.clusters LIMIT 100",  # literal str params
        "SELECT * FROM system.query_log WHERE event_time > toDateTime('2023-07-05 14:24:00') AND event_time < toDateTime('2023-07-05T14:34:00')",  # datetimes
        """SELECT
            count() as nb_query,
            user,
            query,
            sum(memory_usage) AS memory,
            normalized_query_hash
        FROM
            system.query_log
        WHERE
            (event_time >= (now() - toIntervalDay(1)))
            AND query_kind = 'Select'
            AND type = 'QueryFinish'
            and user != 'monitoring-internal'
        GROUP BY
            normalized_query_hash,
            query,
            user
        ORDER BY
            memory DESC
        """,
        "SELECT hostname(), avg(query_duration_ms) FROM clusterAllReplicas('default', system.query_log) GROUP BY hostname()",
    ],
)
@pytest.mark.events_db
def test_is_valid_system_query(sql_query: str) -> None:
    # ClickHouse creates system.query_log on its first flush, a few seconds after
    # it starts, so a test that runs early would find no table to validate against.
    get_cluster(StorageSetKey.EVENTS).get_query_connection(ClickhouseClientSettings.QUERY).execute(
        "SYSTEM FLUSH LOGS"
    )
    assert is_valid_system_query(
        settings.CLUSTERS[0]["host"], int(settings.CLUSTERS[0]["port"]), "errors", sql_query, False
    )


@pytest.mark.parametrize(
    "sql_query",
    [
        "SHOW TABLES;",  # non select statement
        "SELECT * FROM my_table;",  # not allowed table
        "SELECT * from system.metrics"  # system table not on allowed list
        "with sum(bytes) as s select s from system.parts group by table;",  # sorry not allowed WITH
        "SELECT 1; SELECT 2;"  # no multiple statements
        "SELECT * FROM system.clusters c INNER JOIN my_table m ON c.cluster == m.something",  # no join
        "SELECT * from system.as1",  # invalid system table format
        """SELECT
            count() as nb_query,
            user,
            query,
            sum(memory_usage) AS memory,
            normalized_query_hash
        FROM
            clusterAllReplicas(default, system.query_log)
        WHERE
            (event_time >= (now() - toIntervalDay(1)))
            AND query_kind = 'Select'
            AND type = 'QueryFinish'
            and user != 'monitoring-internal'
        GROUP BY
            normalized_query_hash,
            query,
            user
        ORDER BY
            memory DESC;
        """,
    ],
)
@pytest.mark.events_db
def test_invalid_system_query(sql_query: str) -> None:
    # These queries are rejected either by Snuba's own validation
    # (InvalidCustomQuery) or by ClickHouse when EXPLAIN runs on a
    # malformed/non-SELECT statement (ClickhouseError).
    with pytest.raises((InvalidCustomQuery, ClickhouseError)):
        is_valid_system_query(
            settings.CLUSTERS[0]["host"],
            int(settings.CLUSTERS[0]["port"]),
            "errors",
            sql_query,
            False,
        )


@pytest.mark.events_db
def test_merge_table_function_is_rejected() -> None:
    # merge() is valid ClickHouse SQL. EXPLAIN succeeds, then
    # is_query_using_only_system_tables rejects it because the analyzer
    # does not resolve merge() to system.* tables.
    with pytest.raises(InvalidCustomQuery, match="merge"):
        is_valid_system_query(
            settings.CLUSTERS[0]["host"],
            int(settings.CLUSTERS[0]["port"]),
            "errors",
            f"SELECT * FROM merge('{settings.CLUSTERS[0]['database']}', 'errors.*')",
            False,
        )


@pytest.mark.parametrize(
    "sql_query, expected",
    [
        pytest.param(
            "SELECT count() FROM errors_local",
            ["errors_local", "ClickHouse Tracing"],
            id="data table",
        ),
        pytest.param(
            "SELECT count() FROM errors_local FINAL",
            ["errors_local. To query a data table", "ClickHouse Tracing"],
            id="data table with FINAL",
        ),
        pytest.param(
            f"SELECT count() FROM merge('{settings.CLUSTERS[0]['database']}', 'errors.*')",
            ["merge"],
            id="table function",
        ),
        pytest.param(
            "ALTER TABLE errors_local DELETE WHERE 1 = 0",
            ["ALTER", "need sudo mode"],
            id="alter without sudo",
        ),
        pytest.param(
            "INSERT INTO errors_local SELECT * FROM errors_local WHERE 0",
            ["INSERT"],
            id="insert",
        ),
        pytest.param(
            "OPTIMIZE TABLE errors_local FINAL",
            ["OPTIMIZE", "sudo mode"],
            id="optimize without sudo",
        ),
        pytest.param(
            "SYSTEM FLUSH LOGS",
            ["SYSTEM", "sudo mode"],
            id="system without sudo",
        ),
    ],
)
@pytest.mark.events_db
def test_rejected_system_query_says_why(sql_query: str, expected: list[str]) -> None:
    with pytest.raises(InvalidCustomQuery) as exc_info:
        validate_query(
            settings.CLUSTERS[0]["host"],
            int(settings.CLUSTERS[0]["port"]),
            "errors",
            sql_query,
            False,
            False,
        )
    message = exc_info.value.message
    assert message != "Query is invalid"
    for text in expected:
        assert text in message


@pytest.mark.parametrize("sudo_mode", [False, True])
@pytest.mark.parametrize(
    "sql_query, statement",
    [
        pytest.param("DROP DATABASE scratch_db", "DROP", id="drop database"),
        pytest.param(
            "ALTER TABLE errors_local DELETE WHERE has(tags.key, ['a'])",
            "ALTER",
            id="alter the sudo pattern doesn't match",
        ),
    ],
)
@pytest.mark.events_db
def test_statement_sudo_cannot_run_says_why(
    sql_query: str, statement: str, sudo_mode: bool
) -> None:
    # These writes aren't among the commands sudo mode runs, so the message
    # must not tell people without sudo to turn it on.
    with pytest.raises(InvalidCustomQuery) as exc_info:
        validate_query(
            settings.CLUSTERS[0]["host"],
            int(settings.CLUSTERS[0]["port"]),
            "errors",
            sql_query,
            sudo_mode,
            False,
        )
    message = exc_info.value.message
    assert statement in message
    assert "even with sudo" in message
    assert "need sudo mode" not in message


@pytest.mark.parametrize(
    "sudo_query, expected",
    [
        ("SYSSSSSSSTEM DO SOMETHING", False),
        ("SYSTEM STOP MERGES", True),
        ("SYSTEM STOP TTL MERGES", True),
        ("KILL MUTATION WHERE mutation_id='0000000000'", True),
        ("system STOP MerGes", True),
        ("SYSTEM RESTART REPLICA eap_items_2_local", True),
        ("SYSTEM RESTART REPLICA default.eap_items_2_local", True),
        ("SYSTEM RESTART REPLICA `default`.`eap_items_2_local`", True),
        ("SYSTEM SYNC REPLICA default.eap_items_2_local LIGHTWEIGHT", True),
        ("system shutdown.", False),
        ("system SHUTDOWN", False),
        ("system KILL", False),
        ("ALTER TABLE eap_spans_local_merge DROP PARTITION '1970-01-01'", True),
        ("CREATE TABLE eap_spans_local_merge (all my fieds)", True),
        ("OPTIMIZE TABLE eap_spans_local", True),
        ("optimize table eap_spans_local", True),
        ("optimize   TABLE eap_spans_local", True),
        ("DROP TABLE eap_spans_local", True),
        ("drop table eap_spans_local", True),
        ("DROP TABLE IF EXISTS eap_spans_local", True),
        (
            "DROP TABLE IF EXISTS default.eap_items_1_dist ON CLUSTER 'snuba-events-analytics-platform' SYNC;",
            True,
        ),
        (
            "SYSTEM DROP REPLICA 'snuba-events-analytics-platform-2-2' FROM ZKPATH '/clickhouse/tables/events_analytics_platform/2/default/eap_spans_2_local'",
            True,
        ),
    ],
)
@pytest.mark.events_db
def test_sudo_queries(sudo_query: str, expected: bool) -> None:
    if expected:
        validate_query(
            settings.CLUSTERS[0]["host"],
            int(settings.CLUSTERS[0]["port"]),
            "errors",
            sudo_query,
            True,
            False,
        )  # Should no-op
    else:
        with pytest.raises((InvalidCustomQuery, ClickhouseError)):
            validate_query(
                settings.CLUSTERS[0]["host"],
                int(settings.CLUSTERS[0]["port"]),
                "errors",
                sudo_query,
                True,
                False,
            )


@pytest.mark.parametrize(
    "query, roles, sudo_mode, expect_authorized, expect_valid",
    [
        pytest.param(
            "SYSTEM START MERGES",
            [ROLES["ClickhouseAdmin"], ROLES["ProductTools"]],
            True,
            True,
            True,
            id="Admin user",
        ),
        pytest.param(
            "SYSTEM START MERGES",
            [ROLES["ClickhouseAdmin"], ROLES["ProductTools"]],
            False,
            True,
            False,
            id="Admin not using sudo",
        ),
        pytest.param(
            "SYSTEM START MERGES",
            [ROLES["ProductTools"]],
            True,
            False,
            True,
            id="Not admin trying to use sudo",
        ),
        pytest.param(
            "SYSTEM START MERGES",
            [ROLES["ProductTools"]],
            False,
            True,
            False,
            id="Not admin not trying sudo. Query invalid",
        ),
    ],
)
@pytest.mark.events_db
def test_run_sudo_queries(
    query: str,
    roles: Sequence[Role],
    sudo_mode: bool,
    expect_authorized: bool,
    expect_valid: bool,
) -> None:
    def run_query() -> None:
        run_system_query_on_host_with_sql(
            settings.CLUSTERS[0]["host"],
            int(settings.CLUSTERS[0]["port"]),
            "errors",
            query,
            sudo_mode,
            False,
            AdminUser(
                "me@myself.org",
                "me@myself.org",
                roles,
            ),
        )

    if not expect_authorized:
        with pytest.raises(UnauthorizedForSudo):
            run_query()
    elif not expect_valid:
        with pytest.raises((InvalidCustomQuery, ClickhouseError)):
            run_query()
    else:
        run_query()


@pytest.mark.parametrize(
    "revert_after, expected",
    [
        pytest.param("1day", {"revert_after": "1day"}, id="temporary change"),
        pytest.param(None, {}, id="permanent change"),
    ],
)
def test_sudo_audit_log_records_revert_after(
    revert_after: str | None, expected: dict[str, str]
) -> None:
    from snuba.admin.clickhouse import system_queries

    with (
        patch.object(system_queries, "validate_query"),
        patch.object(system_queries, "_run_sql_query_on_host"),
        patch.object(system_queries.audit_log, "record") as mock_record,
    ):
        run_system_query_on_host_with_sql(
            "host",
            9000,
            "errors",
            "SYSTEM STOP MERGES",
            True,
            False,
            AdminUser("me@myself.org", "me@myself.org", [ROLES["ClickhouseAdmin"]]),
            revert_after=revert_after,
        )

    data = mock_record.call_args.args[2]
    assert {k: v for k, v in data.items() if k == "revert_after"} == expected
    assert mock_record.call_args.kwargs["notify"] is True


@pytest.mark.parametrize(
    "sudo_mode, expected_helper",
    [
        pytest.param(
            False,
            "get_ro_clusterless_node_connection",
            id="Non-sudo clusterless uses readonly credentials",
        ),
        pytest.param(
            True,
            "get_clusterless_node_connection",
            id="Sudo clusterless uses cluster admin credentials",
        ),
    ],
)
def test_clusterless_uses_readonly_for_non_sudo(sudo_mode: bool, expected_helper: str) -> None:
    """
    Non-sudo clusterless system queries must connect with the global readonly
    user. Without this, the default NOOP auth provider would let anonymous
    users run queries against ClickHouse with the full cluster admin
    credentials, leaking sensitive data via system tables.
    """
    from unittest.mock import patch

    from snuba.admin.clickhouse import system_queries

    mock_result = type("MockResult", (), {"results": []})()
    forbidden = (
        "get_clusterless_node_connection"
        if expected_helper == "get_ro_clusterless_node_connection"
        else "get_ro_clusterless_node_connection"
    )

    with (
        patch.object(system_queries, expected_helper) as mock_used,
        patch.object(system_queries, forbidden) as mock_forbidden,
    ):
        mock_used.return_value.execute.return_value = mock_result

        system_queries._run_sql_query_on_host(
            "host",
            9000,
            "errors",
            "SELECT * FROM system.clusters",
            sudo_mode,
            True,
        )

        assert mock_used.called, f"Expected {expected_helper} to be used"
        assert not mock_forbidden.called, f"{forbidden} must not be used in this mode"


@pytest.mark.parametrize(
    "helper_name, client_settings",
    [
        pytest.param(
            "get_clusterless_node_connection",
            ClickhouseClientSettings.QUERY,
            id="sudo clusterless helper",
        ),
        pytest.param(
            "get_ro_clusterless_node_connection",
            ClickhouseClientSettings.QUERY,
            id="readonly clusterless helper",
        ),
    ],
)
def test_clusterless_rejects_unvalidated_host(
    helper_name: str, client_settings: ClickhouseClientSettings
) -> None:
    """
    Regression for EAP-488: the clusterless helpers used to acquire a
    ClickhousePool against any attacker-supplied host/port, which leaked the
    configured ClickHouse user/password to the node (the driver's
    first hello packet, or the HTTP auth header). Both helpers must now call
    _validate_node before acquiring the pool, so an invalid host produces
    InvalidNodeError and no credentials ever leave the process.
    """
    from snuba.admin.clickhouse import common

    helper = getattr(common, helper_name)

    with (
        patch.object(
            common,
            "_validate_node",
            side_effect=InvalidNodeError("host not in cluster"),
        ) as mock_validate,
        patch.object(common, "build_pool") as mock_pool,
    ):
        with pytest.raises(InvalidNodeError):
            helper("attacker.example.com", 9009, "errors", client_settings)

        assert mock_validate.called, "_validate_node must run before pool acquisition"
        assert not mock_pool.called, (
            "A pool must not be acquired for an unvalidated host — "
            "doing so would transmit ClickHouse credentials to the attacker"
        )


@pytest.mark.parametrize(
    "helper_name, client_settings",
    [
        pytest.param(
            "get_clusterless_node_connection",
            ClickhouseClientSettings.INTERNAL,
            id="sudo clusterless helper",
        ),
        pytest.param(
            "get_ro_clusterless_node_connection",
            ClickhouseClientSettings.QUERY,
            id="readonly clusterless helper",
        ),
    ],
)
def test_clusterless_validate_node_false_skips_membership_check(
    helper_name: str, client_settings: ClickhouseClientSettings
) -> None:
    """Allowlisted hosts skip _validate_node and keep the port they were given."""
    from snuba.admin.clickhouse import common

    with (
        patch.object(
            common,
            "_validate_node",
            side_effect=InvalidNodeError("host not in cluster"),
        ) as mock_validate,
        patch.object(common, "build_pool") as mock_pool,
    ):
        mock_pool.return_value = MagicMock()
        getattr(common, helper_name)(
            "snuba-outcomes-query-arm-1-1",
            8123,
            "errors",
            client_settings,
            validate_node=False,
        )

        mock_validate.assert_not_called()
        assert mock_pool.called
        node = mock_pool.call_args.args[1]
        assert node.host_name == "snuba-outcomes-query-arm-1-1"
        assert node.port == 8123


@pytest.mark.parametrize(
    "sudo_mode, helper_name",
    [
        pytest.param(False, "get_ro_clusterless_node_connection", id="readonly"),
        pytest.param(True, "get_clusterless_node_connection", id="sudo"),
    ],
)
def test_clusterless_query_skips_validation_for_allowlisted_host(
    sudo_mode: bool, helper_name: str
) -> None:
    """
    Manual host entry against a host on ADMIN_ALLOWED_HOSTS_OPTION connects
    without a cluster-membership check, so a node that has been provisioned but
    not yet added to Snuba cluster config can be queried. The typed port is used
    as-is rather than being rewritten to the cluster's port.
    """
    from snuba.admin.clickhouse import system_queries

    with (
        override_options(
            SNUBA_OPTIONS_NAMESPACE,
            {ADMIN_ALLOWED_HOSTS_OPTION: ["snuba-outcomes-query-arm-1-1"]},
        ),
        patch.object(system_queries, helper_name) as mock_helper,
    ):
        mock_helper.return_value.execute.return_value = MagicMock(results=[])

        system_queries._run_sql_query_on_host(
            "snuba-outcomes-query-arm-1-1",
            8123,
            "errors",
            "SELECT * FROM system.clusters",
            sudo_mode,
            True,
        )

    assert mock_helper.call_args.kwargs["validate_node"] is False
    assert mock_helper.call_args.args[:2] == ("snuba-outcomes-query-arm-1-1", 8123)


@pytest.mark.parametrize(
    "sudo_mode, helper_name",
    [
        pytest.param(False, "get_ro_clusterless_node_connection", id="readonly"),
        pytest.param(True, "get_clusterless_node_connection", id="sudo"),
    ],
)
def test_clusterless_query_validates_non_allowlisted_host(
    sudo_mode: bool, helper_name: str
) -> None:
    """A host that is not allowlisted still has to be a member of the cluster."""
    from snuba.admin.clickhouse import system_queries

    with (
        override_options(
            SNUBA_OPTIONS_NAMESPACE,
            {ADMIN_ALLOWED_HOSTS_OPTION: ["snuba-outcomes-query-arm-1-1"]},
        ),
        patch.object(system_queries, helper_name) as mock_helper,
    ):
        mock_helper.return_value.execute.return_value = MagicMock(results=[])

        system_queries._run_sql_query_on_host(
            "attacker.example.com",
            9009,
            "errors",
            "SELECT * FROM system.clusters",
            sudo_mode,
            True,
        )

    assert mock_helper.call_args.kwargs["validate_node"] is True


def test_clusterless_explain_skips_validation_for_allowlisted_host() -> None:
    """
    Query validation runs EXPLAIN on the target host, so it has to accept the
    allowlisted host too — otherwise validation rejects the query before the
    read ever reaches the node.
    """
    from snuba.admin.clickhouse import system_queries

    with (
        override_options(
            SNUBA_OPTIONS_NAMESPACE,
            {ADMIN_ALLOWED_HOSTS_OPTION: ["snuba-outcomes-query-arm-1-1:9000"]},
        ),
        patch.object(system_queries, "get_ro_clusterless_node_connection") as mock_helper,
    ):
        system_queries._run_explain_on_host(
            "snuba-outcomes-query-arm-1-1",
            9000,
            "errors",
            "EXPLAIN AST SELECT * FROM system.clusters",
            True,
        )

    assert mock_helper.call_args.kwargs["validate_node"] is False


def test_non_clusterless_ignores_allowlist() -> None:
    """
    The allowlist only relaxes manual host entry. Node-picker queries stay on
    the membership-checked helpers.
    """
    from snuba.admin.clickhouse import system_queries

    with (
        override_options(
            SNUBA_OPTIONS_NAMESPACE,
            {ADMIN_ALLOWED_HOSTS_OPTION: ["snuba-outcomes-query-arm-1-1"]},
        ),
        patch.object(system_queries, "get_ro_node_connection") as mock_ro,
        patch.object(system_queries, "get_ro_clusterless_node_connection") as mock_clusterless,
    ):
        mock_ro.return_value.execute.return_value = MagicMock(results=[])

        system_queries._run_sql_query_on_host(
            "snuba-outcomes-query-arm-1-1",
            8123,
            "errors",
            "SELECT * FROM system.clusters",
            False,
            False,
        )

    assert mock_ro.called
    assert not mock_clusterless.called
    assert "validate_node" not in mock_ro.call_args.kwargs


@pytest.mark.parametrize(
    "helper_name",
    [
        "get_ro_node_connection",
        "get_sudo_node_connection",
        "get_clusterless_node_connection",
        "get_ro_clusterless_node_connection",
    ],
)
def test_by_host_connection_uses_default_http_port(helper_name: str) -> None:
    """
    By-host helpers target a replica. Replicas listen on 8123, not the
    cluster Envoy port from get_port().
    """
    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import (
        DEFAULT_CLICKHOUSE_HTTP_PORT,
        ClickhouseCluster,
    )

    helper = getattr(common, helper_name)

    # A port that is deliberately not the well-known default, so the assertions
    # below distinguish "used the default" from "used the cluster's port" even
    # if the test cluster happens to be configured with the default port.
    sentinel_cluster_http_port = 65432

    with (
        patch.object(common, "_validate_node"),  # treat the host as valid
        patch.object(
            ClickhouseCluster,
            "get_port",
            return_value=sentinel_cluster_http_port,
        ),
        patch.object(common, "build_pool") as mock_pool,
    ):
        helper(
            "specific-node.example.com",
            9000,
            "errors",
            ClickhouseClientSettings.QUERY,
        )

    assert mock_pool.called, "expected a pool to be acquired for a valid host"
    node = mock_pool.call_args.args[1]
    assert node.port == DEFAULT_CLICKHOUSE_HTTP_PORT
    assert node.port != sentinel_cluster_http_port, (
        "by-host connections must not use the cluster's configured port"
    )


def test_is_valid_node_accepts_query_endpoint_when_topology_fails() -> None:
    """Configured query endpoint must stay valid if topology discovery fails."""
    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import ClickhouseCluster, ClickhouseNode

    cluster = MagicMock(spec=ClickhouseCluster)
    query_node = ClickhouseNode("query", 9000)
    cluster.get_query_node.return_value = query_node
    cluster.get_port.return_value = 8123
    cluster.get_local_nodes.side_effect = Exception("topology down")
    cluster.get_distributed_nodes.side_effect = Exception("topology down")

    assert common.is_valid_node("query", 8123, cluster) is True


def test_is_valid_node_rejects_unknown_host_when_topology_fails() -> None:
    from snuba.admin.clickhouse import common
    from snuba.admin.clickhouse.common import InvalidNodeError
    from snuba.clusters.cluster import ClickhouseCluster, ClickhouseNode

    cluster = MagicMock(spec=ClickhouseCluster)
    cluster.get_query_node.return_value = ClickhouseNode("query", 9000)
    cluster.get_port.return_value = 8123
    cluster.get_local_nodes.side_effect = Exception("topology down")
    cluster.get_distributed_nodes.side_effect = Exception("topology down")

    with pytest.raises(InvalidNodeError):
        common.is_valid_node("attacker.example.com", 8123, cluster)


def test_is_valid_node_accepts_discovered_storage_node() -> None:
    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import ClickhouseCluster, ClickhouseNode

    cluster = MagicMock(spec=ClickhouseCluster)
    query_node = ClickhouseNode("query", 9000)
    storage_node = ClickhouseNode("storage", 8123)
    cluster.get_query_node.return_value = query_node
    cluster.get_port.return_value = 8123
    cluster.get_local_nodes.return_value = [storage_node]
    cluster.get_distributed_nodes.return_value = []

    assert common.is_valid_node("storage", 8123, cluster) is True


def test_is_valid_node_uses_known_nodes_without_rediscovery() -> None:
    """Callers with a topology snapshot must not re-query discovery."""
    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import ClickhouseCluster, ClickhouseNode

    cluster = MagicMock(spec=ClickhouseCluster)
    query_node = ClickhouseNode("query", 9000)
    storage_node = ClickhouseNode("storage", 8123)
    cluster.get_query_node.return_value = query_node
    cluster.get_port.return_value = 8123
    cluster.get_local_nodes.side_effect = Exception("should not rediscover")
    cluster.get_distributed_nodes.side_effect = Exception("should not rediscover")

    assert (
        common.is_valid_node(
            "storage",
            8123,
            cluster,
            known_nodes=[query_node, storage_node],
        )
        is True
    )
    cluster.get_local_nodes.assert_not_called()
    cluster.get_distributed_nodes.assert_not_called()


def test_ro_cluster_node_connection_uses_validated_readonly_pool() -> None:
    """Cluster-scoped admin lookups must stay on the validated readonly path."""
    from unittest.mock import MagicMock

    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import ClickhouseCluster, ClickhouseNode

    cluster = MagicMock(spec=ClickhouseCluster)
    cluster.get_database.return_value = "default"
    cluster.get_secure.return_value = False
    cluster.get_ca_certs.return_value = None
    cluster.get_verify.return_value = False
    cluster.get_port.return_value = 8123
    cluster.get_query_node.return_value = ClickhouseNode("query", 8123)
    node = ClickhouseNode("storage", 8123)
    known_nodes = [cluster.get_query_node.return_value, node]

    with (
        patch.object(common, "_validate_node") as mock_validate,
        patch.object(settings, "CLICKHOUSE_READONLY_USER", "ro_user"),
        patch.object(settings, "CLICKHOUSE_READONLY_PASSWORD", "ro_pass"),
        patch.object(common, "build_pool") as mock_pool,
    ):
        common.get_ro_cluster_node_connection(
            cluster, node, ClickhouseClientSettings.QUERY, known_nodes=known_nodes
        )

    mock_validate.assert_called_once_with("storage", 8123, cluster, None, known_nodes=known_nodes)
    assert mock_pool.called
    assert mock_pool.call_args.args[2] == "ro_user"
    assert mock_pool.call_args.args[3] == "ro_pass"


def test_query_node_connection_uses_cluster_http_port() -> None:
    """
    Counterpart to test_by_host_connection_uses_default_http_port: the
    query-node helper (get_ro_query_node_connection — used by the tracing,
    querylog and outcomes tools) connects to the cluster's *configured query
    endpoint*, the same host the normal read path reaches on
    cluster.get_port(). That endpoint may be a load balancer on a
    non-default HTTP port, so this path must keep using cluster.get_port()
    rather than the by-host default — otherwise the HTTP driver would send those
    tools to the wrong port.
    """
    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import ClickhouseCluster

    # A port that is deliberately not the well-known default, so the assertion
    # below proves the query-node path uses the cluster's configured port and
    # not the by-host default.
    sentinel_cluster_http_port = 65432

    with (
        patch.object(common, "_validate_node"),  # treat the host as valid
        patch.object(
            ClickhouseCluster,
            "get_port",
            return_value=sentinel_cluster_http_port,
        ),
        patch.object(common, "build_pool") as mock_pool,
    ):
        common.get_ro_query_node_connection("errors", ClickhouseClientSettings.QUERY)

    assert mock_pool.called, "expected a pool to be acquired for the query node"
    node = mock_pool.call_args.args[1]
    assert node.port == sentinel_cluster_http_port, (
        "the query-node connection must use the cluster's configured port"
    )


def test_ro_profiles_use_matching_credentials() -> None:
    """QUERY uses the readonly user; OUTCOMES_ANALYZER uses the trace user."""
    from snuba.admin.clickhouse import common

    with (
        patch.object(common, "_validate_node"),
        patch.object(settings, "CLICKHOUSE_READONLY_USER", "ro_user"),
        patch.object(settings, "CLICKHOUSE_TRACE_USER", "trace_user"),
        patch.object(common, "build_pool") as mock_pool,
    ):
        common.get_ro_query_node_connection("errors", ClickhouseClientSettings.QUERY)
        common.get_ro_query_node_connection("errors", ClickhouseClientSettings.OUTCOMES_ANALYZER)

    profiles = [call.args[0] for call in mock_pool.call_args_list]
    usernames = [call.args[2] for call in mock_pool.call_args_list]
    assert profiles == [
        ClickhouseClientSettings.QUERY,
        ClickhouseClientSettings.OUTCOMES_ANALYZER,
    ]
    assert usernames == ["ro_user", "trace_user"]


def test_validated_pool_propagates_cluster_tls_settings() -> None:
    """Admin pools must inherit the cluster TLS config, not hardcode insecure."""
    from snuba.admin.clickhouse import common
    from snuba.clusters.cluster import ClickhouseCluster

    with (
        patch.object(common, "_validate_node"),
        patch.object(ClickhouseCluster, "get_secure", return_value=True),
        patch.object(ClickhouseCluster, "get_ca_certs", return_value="/etc/ssl/certs/ca.pem"),
        patch.object(ClickhouseCluster, "get_verify", return_value=True),
        patch.object(common, "build_pool") as mock_pool,
    ):
        common.get_ro_query_node_connection("errors", ClickhouseClientSettings.QUERY)

    assert mock_pool.called
    kwargs = mock_pool.call_args.kwargs
    assert kwargs["secure"] is True
    assert kwargs["ca_certs"] == "/etc/ssl/certs/ca.pem"
    assert kwargs["verify"] is True


@pytest.mark.parametrize(
    "sql_query, sudo_mode",
    [
        ("SELECT * FROM system.clusters;", True),
        ("SELECT * FROM system.clusters;", False),
    ],
)
@pytest.mark.events_db
def test_sudo_mode_skips_experimental_analyzer(sql_query: str, sudo_mode: bool) -> None:
    """
    Test that when sudo_mode=True, the experimental analyzer setting is not
    appended to the EXPLAIN QUERY TREE command.
    """
    from unittest.mock import patch

    with patch("snuba.admin.clickhouse.system_queries._run_explain_on_host") as mock_run:
        # Mock the response to simulate successful validation
        mock_result = type("MockResult", (), {"results": []})()
        mock_run.return_value = mock_result

        # We don't care if validation fails, we just want to check the query
        with contextlib.suppress(Exception):
            is_valid_system_query(
                settings.CLUSTERS[0]["host"],
                int(settings.CLUSTERS[0]["port"]),
                "errors",
                sql_query,
                False,
                sudo_mode,
            )

        # Check that the EXPLAIN QUERY TREE was called
        calls = [call for call in mock_run.call_args_list if "EXPLAIN QUERY TREE" in str(call)]
        assert len(calls) > 0, "Expected EXPLAIN QUERY TREE to be called"

        # Get the explain query from the call - it's the 4th positional argument (index 3)
        # call signature: _run_explain_on_host(host, port, storage, sql, clusterless)
        explain_query = calls[0][0][3]  # Fourth argument is the SQL query

        if sudo_mode:
            # Should NOT contain the experimental analyzer setting
            assert "allow_experimental_analyzer" not in explain_query, (
                f"Sudo mode should not use experimental analyzer, but got: {explain_query}"
            )
        else:
            # Should contain the experimental analyzer setting
            assert "allow_experimental_analyzer" in explain_query, (
                f"Non-sudo mode should use experimental analyzer, but got: {explain_query}"
            )


# Names that acquire a ClickhousePool (and therefore send credentials to a
# node). Any of these in admin code must sit behind _validate_node.
_POOL_ACQUISITION_NAMES = frozenset(
    {
        "build_pool",
        "get_node_connection",
        "ClickhouseConnectPool",
    }
)


def _find_clickhouse_pool_calls(tree: ast.AST) -> list[tuple[ast.Call, list[str]]]:
    """
    Walks an AST and returns every pool-acquisition call site (cache accessor
    or direct pool construction), paired with the chain of enclosing function
    names (outermost first) so the regression guard below can assert *where*
    acquisition happens.
    """
    results: list[tuple[ast.Call, list[str]]] = []

    class Visitor(ast.NodeVisitor):
        def __init__(self) -> None:
            self.scope: list[str] = []

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def visit_Call(self, node: ast.Call) -> None:
            func = node.func
            name = (
                func.id
                if isinstance(func, ast.Name)
                else func.attr
                if isinstance(func, ast.Attribute)
                else None
            )
            if name in _POOL_ACQUISITION_NAMES:
                results.append((node, list(self.scope)))
            self.generic_visit(node)

    Visitor().visit(tree)
    return results


def test_no_direct_clickhouse_pool_construction_in_admin() -> None:
    """
    Defense-in-depth for EAP-488: a ClickhousePool ships the configured
    user/password to the node (the driver's first hello packet, or
    the HTTP auth header), so any admin code path that acquires one against a
    caller-supplied host leaks credentials to whatever listener answers.
    `_build_validated_pool` in snuba/admin/clickhouse/common.py is the single
    chokepoint that runs `_validate_node` first — every other admin module
    must go through it.

    "Acquiring" a pool means either constructing one of the pool
    implementations directly or fetching one from the shared connection cache
    via `get_node_connection`. This test enforces that structural invariant by
    AST-walking every snuba/admin/**/*.py file:

    * common.py may only acquire a pool from inside `_build_validated_pool`.
    * No other admin module may acquire a pool at all.

    If this fails, a new caller has likely re-introduced the vulnerability.
    """
    admin_root = Path(__file__).resolve().parents[2] / "snuba" / "admin"
    assert admin_root.is_dir(), f"expected admin root at {admin_root}"

    common_path = admin_root / "clickhouse" / "common.py"
    offenders: list[str] = []

    for py_file in sorted(admin_root.rglob("*.py")):
        tree = ast.parse(py_file.read_text(), filename=str(py_file))
        for call, scope in _find_clickhouse_pool_calls(tree):
            rel = py_file.relative_to(admin_root.parent.parent)
            location = f"{rel}:{call.lineno}"
            if py_file == common_path:
                if scope != ["_build_validated_pool"]:
                    offenders.append(
                        f"{location} acquires a ClickhousePool inside "
                        f"{'.'.join(scope) or '<module>'} — must be inside "
                        "_build_validated_pool so _validate_node runs first."
                    )
            else:
                offenders.append(
                    f"{location} acquires a ClickhousePool directly — call "
                    "_build_validated_pool (or a helper that wraps it) so "
                    "_validate_node guards the host before credentials are sent."
                )

    assert not offenders, "\n".join(offenders)
