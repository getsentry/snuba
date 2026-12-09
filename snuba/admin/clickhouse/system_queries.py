import re

from snuba.admin.audit_log.action import AuditLogAction
from snuba.admin.audit_log.base import AuditLog
from snuba.admin.auth_roles import ExecuteSudoSystemQuery
from snuba.admin.clickhouse.common import (
    InvalidCustomQuery,
    get_clusterless_node_connection,
    get_ro_clusterless_node_connection,
    get_ro_node_connection,
    get_sudo_node_connection,
    host_is_allowlisted,
)
from snuba.admin.user import AdminUser
from snuba.clickhouse.error_codes import ErrorCodes
from snuba.clickhouse.errors import ClickhouseError
from snuba.clickhouse.pool import ClickhouseResult
from snuba.clusters.cluster import ClickhouseClientSettings
from snuba.utils.serializable_exception import SerializableException

audit_log = AuditLog()


class UnauthorizedForSudo(SerializableException):
    pass


def _client_settings_for_storage(storage_name: str) -> ClickhouseClientSettings:
    if storage_name == "querylog":
        # querylog uses the QUERYLOG profile rather than QUERY purely for its
        # timeout: both send empty ClickHouse settings, but QUERY caps reads at
        # 25s (headroom under the frontend request budget) while QUERYLOG is
        # unbounded. querylog admin queries scan the large system.query_log and
        # can legitimately run longer than that cap, so they must not inherit it.
        return ClickhouseClientSettings.QUERYLOG
    return ClickhouseClientSettings.QUERY


def _validate_clusterless_node(clickhouse_host: str, clickhouse_port: int) -> bool:
    """Whether a manually entered host must be a member of the storage's cluster.

    Hosts listed in ``admin.copy_tables_allowed_target_hosts`` are ones an
    operator has provisioned but not yet added to Snuba's cluster config, so
    topology discovery cannot see them; the allowlist is the vouching mechanism
    in their place. Everything else still has to pass the membership check, so
    an arbitrary host never receives ClickHouse credentials.

    Skipping validation also means the port is used as typed rather than being
    rewritten to the cluster's Envoy/HTTP port, which is what we want for a node
    that is not behind the cluster's proxy yet.
    """
    return not host_is_allowlisted(clickhouse_host, clickhouse_port)


def _run_sql_query_on_host(
    clickhouse_host: str,
    clickhouse_port: int,
    storage_name: str,
    sql: str,
    sudo: bool,
    clusterless_mode: bool,
) -> ClickhouseResult:
    """
    Run the SQL query. It should be validated before getting to this point
    """
    settings = _client_settings_for_storage(storage_name)

    if clusterless_mode:
        # Sudo clusterless queries (SYSTEM, ALTER, DROP, etc.) require the full
        # cluster credentials; read-only clusterless queries use the global
        # readonly user so anonymous/low-privilege admin users cannot connect
        # to ClickHouse with admin credentials via this path.
        validate_node = _validate_clusterless_node(clickhouse_host, clickhouse_port)
        clusterless_connection = (
            get_clusterless_node_connection(
                clickhouse_host,
                clickhouse_port,
                storage_name,
                settings,
                validate_node=validate_node,
            )
            if sudo
            else get_ro_clusterless_node_connection(
                clickhouse_host,
                clickhouse_port,
                storage_name,
                settings,
                validate_node=validate_node,
            )
        )
        if sudo and _is_command_statement(sql):
            return clusterless_connection.command(sql)
        return clusterless_connection.execute(query=sql, with_column_types=True)

    connection = (
        get_ro_node_connection(clickhouse_host, clickhouse_port, storage_name, settings)
        if not sudo
        else get_sudo_node_connection(clickhouse_host, clickhouse_port, storage_name, settings)
    )
    if sudo and _is_command_statement(sql):
        return connection.command(sql)
    return connection.execute(query=sql, with_column_types=True)


def _run_explain_on_host(
    clickhouse_host: str,
    clickhouse_port: int,
    storage_name: str,
    sql: str,
    clusterless_mode: bool,
) -> ClickhouseResult:
    """
    Run an EXPLAIN statement used to validate a system query (the EXPLAIN AST /
    QUERY TREE queries this module issues). Validation explains are always
    read-only, and they go through the pool's ``execute_explain`` rather than
    ``execute`` so they decode correctly on the clickhouse-connect (HTTP) driver
    as well as the native one — over HTTP an EXPLAIN cannot be read back through
    the normal query path.
    """
    settings = _client_settings_for_storage(storage_name)
    connection = (
        get_ro_clusterless_node_connection(
            clickhouse_host,
            clickhouse_port,
            storage_name,
            settings,
            validate_node=_validate_clusterless_node(clickhouse_host, clickhouse_port),
        )
        if clusterless_mode
        else get_ro_node_connection(clickhouse_host, clickhouse_port, storage_name, settings)
    )
    return connection.execute_explain(sql)


DESCRIBE_QUERY_RE = re.compile(
    r"""
        ^ # Start
        (DESC|DESCRIBE)
        \s
        (TABLE)
        \s
        (?P<table_name>[\w\s]+|\*)
        ;? # Optional semicolon
        $ # End
    """,
    re.VERBOSE,
)

SHOW_QUERY_RE = re.compile(
    r"""
        ^ # Start
        (SHOW|show)
        \s
        [\w\s]+
        ;? # Optional semicolon
        $ # End
    """,
    re.VERBOSE,
)

KILL_COMMAND_RE = re.compile(
    r"""
        ^
        (KILL\sMUTATION\sWHERE)
        \s
        .*\s*=\s*.*
        ;?
        $
    """,
    re.IGNORECASE + re.VERBOSE,
)

SYSTEM_COMMAND_RE = re.compile(
    r"""
        ^
        (SYSTEM)
        \s
        (?!SHUTDOWN\b)(?!KILL\b)
        [\w\s'\-_\.`]+ # dots and backticks allow db-qualified table names
        ;? # Optional semicolon
        $
    """,
    re.IGNORECASE + re.VERBOSE,
)

SYSTEM_DROP_COMMAND_RE = re.compile(
    r"""
        ^
        (SYSTEM\s+DROP\s+REPLICA)
        [\w\s,=()*+<>'%\-\/:\.`]+
        ;? # Optional semicolon
        $
    #""",
    re.IGNORECASE + re.VERBOSE,
)

OPTIMIZE_QUERY_RE = re.compile(
    r"""^
        (OPTIMIZE\sTABLE)
        \s
        [\w\s_\-']+
        ;? # Optional semicolon
        $
    """,
    re.IGNORECASE + re.VERBOSE,
)

ALTER_QUERY_RE = re.compile(
    r"""
        ^
        (ALTER|CREATE)
        \s
        [\w\s,=()*+<>'%"\-\/:\.`]+
        ;? # Optional semicolon
        $
    """,
    re.IGNORECASE + re.VERBOSE,
)

DROP_TABLE_QUERY_RE = re.compile(
    r"""
        ^
        (DROP\sTABLE)
        \s
        [\w\s,=()*+<>'%"\-\/:\.`]+
        ;? # Optional semicolon
        $
    """,
    re.IGNORECASE + re.VERBOSE,
)


def is_query_using_only_system_tables(
    clickhouse_host: str,
    clickhouse_port: int,
    storage_name: str,
    sql_query: str,
    clusterless_mode: bool,
    sudo_mode: bool = False,
) -> bool:
    """
    Run the EXPLAIN QUERY TREE on the given sql_query and check that the only tables
    in the query are system tables. Raises InvalidCustomQuery naming the table or
    table function that isn't allowed.
    """
    sql_query = sql_query.strip().rstrip(";") if sql_query.endswith(";") else sql_query
    settings_clause = "" if sudo_mode else " SETTINGS allow_experimental_analyzer = 1"
    explain_query_tree_query = f"EXPLAIN QUERY TREE {sql_query}{settings_clause}"
    explain_query_tree_result = _run_explain_on_host(
        clickhouse_host,
        clickhouse_port,
        storage_name,
        explain_query_tree_query,
        clusterless_mode,
    )

    for line in explain_query_tree_result.results:
        line = line[0].strip()
        # clusterAllReplicas is allowed only when EXPLAIN resolves its table
        # argument to a system.* table below. merge() and other table functions
        # can reach non-system tables the analyzer does not resolve here.
        if (
            line.startswith("TABLE_FUNCTION")
            and "table_function_name: clusterAllReplicas" not in line
        ):
            function = re.search(r"table_function_name:\s*(\w+)", line)
            name = f" {function.group(1)}" if function else ""
            raise InvalidCustomQuery(
                f"System Queries doesn't allow the table function{name}. "
                "Only clusterAllReplicas over system tables is allowed."
            )
        if line.startswith("TABLE"):
            match = re.search(r"table_name:\s*([^\s,]+)", line, re.IGNORECASE)
            if match:
                table_name = match.group(1)
                if not table_name.startswith("system."):
                    raise InvalidCustomQuery(
                        f"System Queries only reads system tables, but this query reads "
                        f"{table_name}. To query a data table, use ClickHouse Tracing."
                    )

    return True


def is_valid_system_query(
    clickhouse_host: str,
    clickhouse_port: int,
    storage_name: str,
    sql_query: str,
    clusterless_mode: bool,
    sudo_mode: bool = False,
) -> bool:
    """
    Validation based on Query Tree and AST to ensure the query is a valid select query.
    Raises InvalidCustomQuery saying why when it isn't.
    """
    explain_ast_query = f"EXPLAIN AST {sql_query}"
    disallowed_ast_nodes = {
        "AlterQuery": "ALTER",
        "AlterCommand": "ALTER",
        "DropQuery": "DROP",
        "InsertQuery": "INSERT",
    }
    explain_ast_result = _run_explain_on_host(
        clickhouse_host,
        clickhouse_port,
        storage_name,
        explain_ast_query,
        clusterless_mode,
    )

    for node, statement in disallowed_ast_nodes.items():
        if any(line[0].lstrip().startswith(node) for line in explain_ast_result.results):
            if statement == "INSERT":
                raise InvalidCustomQuery("System Queries doesn't run INSERT statements.")
            # validate_query has already handled the ALTER and DROP commands
            # that sudo mode runs, so this one can't run with or without sudo.
            raise InvalidCustomQuery(
                f"System Queries can't run this {statement} statement, even with sudo."
            )

    return is_query_using_only_system_tables(
        clickhouse_host, clickhouse_port, storage_name, sql_query, clusterless_mode, sudo_mode
    )


def is_query_show(sql_query: str) -> bool:
    """
    Simple validation to ensure query is a show command
    """
    sql_query = " ".join(sql_query.split())
    match = SHOW_QUERY_RE.match(sql_query)
    return bool(match)


def is_query_describe(sql_query: str) -> bool:
    """
    Simple validation to ensure query is a describe command
    """
    sql_query = " ".join(sql_query.split())
    match = DESCRIBE_QUERY_RE.match(sql_query)
    return bool(match)


def is_system_command(sql_query: str) -> bool:
    """
    Validates whether we are running something like SYSTEM STOP MERGES
    """
    sql_query = " ".join(sql_query.split())
    matches = False
    to_match = [SYSTEM_COMMAND_RE, KILL_COMMAND_RE, SYSTEM_DROP_COMMAND_RE]
    for pattern in to_match:
        matches |= bool(pattern.match(sql_query))
    return matches


def is_query_optimize(sql_query: str) -> bool:
    """
    Validates whether we are running something like OPTIMIZE TABLE ...
    """
    sql_query = " ".join(sql_query.split())
    match = OPTIMIZE_QUERY_RE.match(sql_query)
    return bool(match)


def is_query_alter(sql_query: str) -> bool:
    """
    Validates whether we are running something like ALTER TABLE ...
    """
    sql_query = " ".join(sql_query.split())
    match = ALTER_QUERY_RE.match(sql_query)
    return bool(match)


def is_query_drop(sql_query: str) -> bool:
    """
    Validates whether we are running something like DROP TABLE ...
    """
    sql_query = " ".join(sql_query.split())
    match = DROP_TABLE_QUERY_RE.match(sql_query)
    return bool(match)


def _is_command_statement(sql_query: str) -> bool:
    return (
        is_system_command(sql_query)
        or is_query_alter(sql_query)
        or is_query_optimize(sql_query)
        or is_query_drop(sql_query)
    )


def validate_query(
    clickhouse_host: str,
    clickhouse_port: int,
    storage_name: str,
    system_query_sql: str,
    sudo_mode: bool,
    clusterless_mode: bool,
) -> None:
    if is_query_describe(system_query_sql) or is_query_show(system_query_sql):
        return

    if sudo_mode and (
        is_system_command(system_query_sql)
        or is_query_alter(system_query_sql)
        or is_query_optimize(system_query_sql)
        or is_query_drop(system_query_sql)
    ):
        return

    # Without sudo, commands like OPTIMIZE and SYSTEM would fail ClickHouse's
    # EXPLAIN below with a syntax error, so say what they need instead.
    if _is_command_statement(system_query_sql):
        statement = system_query_sql.split()[0].upper()
        raise InvalidCustomQuery(f"{statement} statements need sudo mode in System Queries.")

    if is_valid_system_query(
        clickhouse_host,
        clickhouse_port,
        storage_name,
        system_query_sql,
        clusterless_mode,
        sudo_mode,
    ):
        if sudo_mode:
            raise InvalidCustomQuery("Query is valid but sudo is not allowed")
        return

    raise InvalidCustomQuery("Query is invalid")


def run_system_query_on_host_with_sql(
    clickhouse_host: str,
    clickhouse_port: int,
    storage_name: str,
    system_query_sql: str,
    sudo_mode: bool,
    clusterless_mode: bool,
    user: AdminUser,
    revert_after: str | None = None,
) -> ClickhouseResult:
    if sudo_mode:
        can_sudo = any(
            isinstance(action, ExecuteSudoSystemQuery)
            for role in user.roles
            for action in role.actions
        )
        if not can_sudo:
            raise UnauthorizedForSudo()

    validate_query(
        clickhouse_host,
        clickhouse_port,
        storage_name,
        system_query_sql,
        sudo_mode,
        clusterless_mode,
    )

    try:
        return _run_sql_query_on_host(
            clickhouse_host,
            clickhouse_port,
            storage_name,
            system_query_sql,
            sudo_mode,
            clusterless_mode,
        )
    except ClickhouseError as exc:
        # Don't send error to Snuba if it is an unknown table or column as it
        # will be too noisy
        if exc.code in (ErrorCodes.UNKNOWN_TABLE, ErrorCodes.UNKNOWN_IDENTIFIER):
            raise InvalidCustomQuery(f"Invalid query: {exc.message} {exc.code}") from exc

        raise
    finally:
        if sudo_mode:
            sudo_data: dict[str, str | int | bool] = {
                "query": system_query_sql,
                "clickhouse_port": clickhouse_port,
                "clickhouse_host": clickhouse_host,
                "storage_name": storage_name,
                "sudo_mode": sudo_mode,
                "clusterless_mode": clusterless_mode,
            }
            # A temporary change, such as a setting, to revert after this
            # long. The notification carries it so someone can be reminded.
            if revert_after:
                sudo_data["revert_after"] = revert_after
            audit_log.record(
                user.email,
                AuditLogAction.RAN_SUDO_SYSTEM_QUERY,
                sudo_data,
                notify=sudo_mode,
            )
        if clusterless_mode and not sudo_mode:
            audit_log.record(
                user.email,
                AuditLogAction.RAN_CLUSTERLESS_SYSTEM_QUERY,
                {
                    "query": system_query_sql,
                    "clickhouse_port": clickhouse_port,
                    "clickhouse_host": clickhouse_host,
                    "storage_name": storage_name,
                    "sudo_mode": sudo_mode,
                    "clusterless_mode": clusterless_mode,
                },
                notify=clusterless_mode,
            )
