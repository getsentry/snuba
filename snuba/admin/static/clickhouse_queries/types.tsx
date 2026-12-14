type ClickhouseNode = {
  host: string;
  port: number;
};

type ClickhouseNodeData = {
  storage_name: string;
  // Storages in one storage set always share a cluster.
  storage_set?: string;
  local_table_name: string;
  local_nodes: ClickhouseNode[];
  dist_nodes: ClickhouseNode[];
  query_node: ClickhouseNode;
};

type QueryRequest = {
  storage: string;
  host: string;
  port: number;
  sql: string;
  sudo: boolean;
  clusterless?: boolean;
  // Set for a temporary sudo change: how long until it should be reverted,
  // such as "1day". The audit-log notification carries it.
  revert_after?: string;
};

type QueryResultColumnMetadata = [string];
type QueryResultRow = [string];

type QueryResult = {
  input_query: string;
  timestamp: number;
  column_names: QueryResultColumnMetadata;
  rows: QueryResultRow[];
  trace_output?: string;
  error?: string;
  // What was run, to load it back into the editor. Results saved before this
  // was recorded don't have it.
  request?: QueryRequest;
};

type PredefinedQuery = {
  name: string;
  sql: string;
  description: string;
};

export { ClickhouseNodeData, QueryRequest, QueryResult, PredefinedQuery };
