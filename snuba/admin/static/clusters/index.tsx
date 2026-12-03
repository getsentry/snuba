import React, { useEffect, useState } from "react";
import { InlineCode } from "@sentry/scraps/code";
import { Spinner } from "@sentry/scraps/spinner";
import { Text } from "@sentry/scraps/text";

import Client from "SnubaAdmin/api_client";
import { Table } from "SnubaAdmin/table";
import { Collapse } from "SnubaAdmin/collapse";
import { ClusterData } from "SnubaAdmin/clusters/types";

function versionsCell(cluster: ClusterData) {
  if (cluster.versions.length === 0 && !cluster.versions_error) {
    return <Text variant="muted">not reported</Text>;
  }

  return (
    <div>
      {cluster.versions.map((version) => (
        <div key={version}>
          <InlineCode variant="neutral">{version}</InlineCode>
        </div>
      ))}
      {cluster.versions_error && (
        <Text variant="danger" size="md">
          {cluster.versions_error}
        </Text>
      )}
    </div>
  );
}

function listCell(values: string[]) {
  if (values.length === 0) {
    return <Text variant="muted">—</Text>;
  }
  return (
    <div>
      {values.map((value) => (
        <div key={value}>{value}</div>
      ))}
    </div>
  );
}

function tablesCell(cluster: ClusterData) {
  if (cluster.tables.length === 0 && !cluster.tables_error) {
    return <Text variant="muted">—</Text>;
  }
  return (
    <div>
      {cluster.tables.length > 0 && (
        <Collapse
          text={`${cluster.tables.length} table${
            cluster.tables.length === 1 ? "" : "s"
          }`}
        >
          <div style={tableListStyle}>
            {cluster.tables.map((table) => (
              <div key={table}>{table}</div>
            ))}
          </div>
        </Collapse>
      )}
      {cluster.tables_error && <Text as="div" variant="danger">{cluster.tables_error}</Text>}
    </div>
  );
}

const tableListStyle = {
  maxHeight: 300,
  overflowY: "auto" as const,
  fontSize: 14,
};

function Clusters(props: { api: Client }) {
  const [clusters, setClusters] = useState<ClusterData[] | null>(null);
  const [fetchError, setFetchError] = useState<string | null>(null);
  const [isLoading, setIsLoading] = useState(false);

  function fetchClusters() {
    setIsLoading(true);
    setFetchError(null);
    props.api
      .getClickhouseClusters()
      .then((res) => setClusters(res))
      .catch((err) => setFetchError(err.message || "Could not load clusters"))
      .finally(() => setIsLoading(false));
  }

  useEffect(() => {
    fetchClusters();
  }, []);

  const rowData = (clusters || []).map((cluster) => [
    cluster.cluster_name,
    versionsCell(cluster),
    listCell(cluster.storage_sets),
    tablesCell(cluster),
  ]);

  return (
    <div>
      {fetchError !== null && <Text as="div" variant="danger">{fetchError}</Text>}
      <div style={{ height: 16 }} />
      {clusters === null ? (
        isLoading && <Spinner />
      ) : (
        <Table
          headerData={[
            "Cluster Name",
            "Distinct Versions",
            "Storage Sets",
            "Tables",
          ]}
          rowData={rowData}
        />
      )}
      <Text as="p" size="md" variant="muted">
        Every ClickHouse cluster this Snuba deployment uses. Versions and tables
        in the <InlineCode variant="neutral">default</InlineCode> database are read across all replicas.
      </Text>
    </div>
  );
}

export default Clusters;
