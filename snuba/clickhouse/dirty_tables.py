"""Find the tables that a test reset needs to truncate.

Shared by the ClickHouse DB fixtures in tests/conftest.py and the test-only
/tests/reset endpoint, so both skip the same tables.
"""

from snuba.clickhouse.pool import ClickhousePool
from snuba.clusters.cluster import ClickhouseNode

_NODE_HAS_KEEPER_CACHE: dict[tuple[str, int], bool] = {}


def node_has_keeper(connection: ClickhousePool, node: ClickhouseNode) -> bool:
    """Whether the node can read system.zookeeper. It can't without a keeper."""
    key = (node.host_name, node.port)
    if key not in _NODE_HAS_KEEPER_CACHE:
        rows = connection.execute(
            "SELECT count() FROM system.tables WHERE database = 'system' AND name = 'zookeeper'"
        )
        _NODE_HAS_KEEPER_CACHE[key] = rows.results[0][0] > 0
    return _NODE_HAS_KEEPER_CACHE[key]


# Replicated tables that keeper still holds insert-deduplication hashes for.
# 25.8 keeps them under blocks/, 26.x under deduplication_hashes/.
_TABLES_WITH_DEDUP_HASHES = """
    OR name IN (
        SELECT table FROM system.replicas
        WHERE database = %(database)s
        AND zookeeper_path IN (
            SELECT path FROM system.zookeeper
            WHERE path IN (
                SELECT zookeeper_path FROM system.replicas WHERE database = %(database)s
            )
            AND name IN ('blocks', 'deduplication_hashes', 'async_blocks')
            AND numChildren > 0
        )
    )
"""


def get_dirty_tables(connection: ClickhousePool, database: str, has_keeper: bool) -> set[str]:
    """Tables where TRUNCATE might still change something.

    A table counts as dirty when any of these is true:
    - It isn't a MergeTree. Other engines don't list parts in system.parts.
    - It has an active part. Count parts, not rows: a TTL merge that removes
      every row leaves an active part with no rows.
    - It has a mutation that isn't done.
    - It isn't Replicated and has any system.mutations entry. TRUNCATE drops
      the finished mutations of a plain MergeTree, but not of a Replicated table.
    - It has an entry in system.replication_queue.
    - With a keeper, it is Replicated and keeper still holds insert-dedup
      hashes for it. Those would turn an identical insert in the next test
      into a no-op.

    Inactive parts don't count. TRUNCATE leaves them behind too, and queries
    don't read them.
    """
    rows = connection.execute(
        f"""
        SELECT name FROM system.tables
        WHERE database = %(database)s
        AND (
            NOT endsWith(engine, 'MergeTree')
            OR name IN (
                SELECT table FROM system.parts WHERE database = %(database)s AND active
            )
            OR name IN (
                SELECT table FROM system.mutations WHERE database = %(database)s AND NOT is_done
            )
            OR (
                NOT startsWith(engine, 'Replicated')
                AND name IN (SELECT table FROM system.mutations WHERE database = %(database)s)
            )
            OR name IN (
                SELECT table FROM system.replication_queue WHERE database = %(database)s
            )
            {_TABLES_WITH_DEDUP_HASHES if has_keeper else ""}
        )
        """,
        {"database": database},
    )
    return {name for (name,) in rows.results}
