#!/usr/bin/env python3
"""Make the ClickHouse server open a new ZooKeeper session.

Temporary harness for the slow distributed migration tests on 26.8. It checks
whether a fresh session clears the slowdown that builds up between runs.
"""

from snuba.clusters.cluster import ClickhouseClientSettings, get_cluster
from snuba.clusters.storage_sets import StorageSetKey


def main() -> None:
    connection = get_cluster(StorageSetKey.EVENTS).get_query_connection(
        ClickhouseClientSettings.QUERY
    )
    connection.execute("SYSTEM RECONNECT ZOOKEEPER")
    print(connection.execute("SELECT * FROM system.zookeeper_connection").results)


if __name__ == "__main__":
    main()
