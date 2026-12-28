from collections.abc import Generator, Iterator

import pytest

from snuba.clusters.cluster import ClickhouseClientSettings, get_cluster
from snuba.clusters.storage_sets import StorageSetKey
from tests.query.allocation_policies.attachment import override_current_eap_policies


@pytest.fixture(autouse=True)
def _attach_current_eap_policies() -> Iterator[None]:
    """RPC tests expect today's EAP policy list + ctor settings, now sourced from options."""
    with override_current_eap_policies():
        yield


@pytest.hookimpl(wrapper=True)
def pytest_runtest_makereport(
    item: pytest.Item,
) -> Generator[None, pytest.TestReport, pytest.TestReport]:
    """Add ClickHouse's view of the worker's database to a failed test's report.

    Some RPC tests occasionally get an empty result right after inserting their
    rows. The query and part logs show whether the rows were there at query time
    and which database the query read.
    """
    report = yield
    if (
        report.when == "call"
        and report.failed
        and "block_clickhouse_db" not in getattr(item, "fixturenames", ())
    ):
        try:
            report.sections.append(("ClickHouse state", _dump_clickhouse_state()))
        except Exception as e:
            report.sections.append(("ClickHouse state", f"dump failed: {e!r}"))
    return report


def _dump_clickhouse_state() -> str:
    cluster = get_cluster(StorageSetKey.EVENTS_ANALYTICS_PLATFORM)
    connection = cluster.get_query_connection(ClickhouseClientSettings.QUERY)
    params = {"database": cluster.get_database()}
    connection.execute("SYSTEM FLUSH LOGS")
    queries = {
        "query_log, last 30s": """
            SELECT event_time_microseconds, type, current_database, tables,
                read_rows, written_rows, result_rows, exception_code,
                ProfileEvents['SelectedMarks'], ProfileEvents['QueryConditionCacheHits'],
                left(replaceAll(query, '\\n', ' '), 200),
                left(substring(query, position(query, ' WHERE ')), 700)
            FROM system.query_log
            WHERE event_time > now() - 30 AND type != 'QueryStart'
                AND query_kind IN ('Select', 'Insert', 'Drop')
                AND (current_database = %(database)s OR has(databases, %(database)s))
                AND NOT arrayAll(
                    t -> startsWith(t, 'system.') OR endsWith(t, '.migrations_local'), tables
                )
            ORDER BY event_time_microseconds
        """,
        "part_log, last 30s": """
            SELECT event_time_microseconds, event_type, table, part_name, rows, error
            FROM system.part_log
            WHERE event_time > now() - 30 AND database = %(database)s
                AND table != 'migrations_local'
            ORDER BY event_time_microseconds
        """,
        "active parts": """
            SELECT table, name, rows, modification_time
            FROM system.parts
            WHERE database = %(database)s AND active
            ORDER BY table, name
        """,
    }
    lines = [f"database: {params['database']}"]
    for title, query in queries.items():
        lines.append(f"-- {title}")
        lines.extend("\t".join(map(str, row)) for row in connection.execute(query, params).results)
    return "\n".join(lines)
