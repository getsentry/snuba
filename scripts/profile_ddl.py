#!/usr/bin/env python3
"""Print where ClickHouse spent query time, from system.query_log.

Temporary harness for the slow distributed migration tests on 26.8.
"""

from snuba.clusters.cluster import ClickhouseClientSettings, get_cluster
from snuba.clusters.storage_sets import StorageSetKey

BY_KIND = """
SELECT
    query_kind,
    is_initial_query,
    count() AS queries,
    round(sum(query_duration_ms) / 1000, 1) AS total_s,
    quantile(0.5)(query_duration_ms) AS p50_ms,
    round(sum(ProfileEvents['ZooKeeperWaitMicroseconds']) / 1e6, 1) AS zk_wait_s,
    sum(ProfileEvents['ZooKeeperTransactions']) AS zk_txns
FROM system.query_log
WHERE type = 'QueryFinish'
GROUP BY query_kind, is_initial_query
ORDER BY total_s DESC
"""

TOP_QUERIES = """
SELECT
    count() AS queries,
    round(sum(query_duration_ms) / 1000, 1) AS total_s,
    quantile(0.5)(query_duration_ms) AS p50_ms,
    round(sum(ProfileEvents['ZooKeeperWaitMicroseconds']) / 1e6, 1) AS zk_wait_s,
    any(substring(replaceRegexpAll(query, '\\\\s+', ' '), 1, 140)) AS sample
FROM system.query_log
WHERE type = 'QueryFinish'
GROUP BY normalized_query_hash
ORDER BY total_s DESC
LIMIT 20
"""

ZNODES = """
SELECT path, name, numChildren
FROM system.zookeeper
WHERE path IN ('/', '/clickhouse', '/clickhouse/task_queue')
ORDER BY path, name
"""

ZK_EVENTS = """
SELECT event, value
FROM system.events
WHERE event LIKE 'ZooKeeper%'
ORDER BY event
"""

ZK_METRICS = """
SELECT metric, value
FROM system.metrics
WHERE metric LIKE 'ZooKeeper%'
ORDER BY metric
"""

ZK_CONNECTION = """
SELECT *
FROM system.zookeeper_connection
"""

ALTER_TREND = """
SELECT
    toStartOfMinute(event_time) AS minute,
    count() AS queries,
    quantile(0.5)(query_duration_ms) AS p50_ms
FROM system.query_log
WHERE type = 'QueryFinish' AND query_kind = 'Alter' AND is_initial_query
GROUP BY minute
ORDER BY minute
"""


def main() -> None:
    connection = get_cluster(StorageSetKey.EVENTS).get_query_connection(
        ClickhouseClientSettings.QUERY
    )
    connection.execute("SYSTEM FLUSH LOGS")
    print(connection.execute("SELECT version()").results)
    for title, sql in (
        ("znodes", ZNODES),
        ("alter p50 by minute", ALTER_TREND),
        ("by kind", BY_KIND),
        ("top queries", TOP_QUERIES),
        ("zookeeper events", ZK_EVENTS),
        ("zookeeper metrics", ZK_METRICS),
        ("zookeeper connection", ZK_CONNECTION),
    ):
        print(f"== {title}")
        for row in connection.execute(sql).results:
            print(" | ".join(str(value) for value in row))


if __name__ == "__main__":
    main()
