import React, { useEffect, useState } from "react";
import { CodeBlock } from "@sentry/scraps/codeBlock";
import { Disclosure } from "@sentry/scraps/disclosure";
import { Stack } from "@sentry/scraps/layout";
import { SegmentedControl } from "@sentry/scraps/segmentedControl";
import { Switch } from "@sentry/scraps/switch";
import { Heading } from "@sentry/scraps/text";
import Client from "SnubaAdmin/api_client";
import QueryEditor from "SnubaAdmin/query_editor";
import { Table } from "SnubaAdmin/table";
import ExecuteButton from "SnubaAdmin/utils/execute_button";
import QueryResultCopier from "SnubaAdmin/utils/query_result_copier";
import { getRecentHistory, setRecentHistory } from "SnubaAdmin/query_history";
import { CustomSelect, getParamFromStorage } from "SnubaAdmin/select";
import { TracingRequest, TracingResult, PredefinedQuery } from "./types";

type QueryState = Partial<TracingRequest>;

const HISTORY_KEY = "tracing_queries";
function QueryDisplay(props: {
  api: Client;
  resultDataPopulator: (
    queryResult: TracingResult,
    showFormatted: boolean
  ) => React.JSX.Element;
  predefinedQueryOptions: Array<PredefinedQuery>;
}) {
  const [storages, setStorages] = useState<string[]>([]);
  const [checkedGatherProfileEvents, setCheckedGatherProfileEvents] = useState<boolean>(true);
  const [query, setQuery] = useState<QueryState>({
    storage: getParamFromStorage("storage"),
    gather_profile_events: checkedGatherProfileEvents
  });
  const [queryResultHistory, setQueryResultHistory] = useState<TracingResult[]>(
    getRecentHistory(HISTORY_KEY)
  );
  const [showFormatted, setShowFormatted] = useState<boolean>(true);

  useEffect(() => {
    props.api.getClickhouseNodes().then((res) => {
      setStorages(res.map((n) => n.storage_name));
    });
  }, []);

  function updateQuerySql(sql: string) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        sql,
      };
    });
  }

  function executeQuery() {
    query.gather_profile_events = checkedGatherProfileEvents;
    return props.api
      .executeTracingQuery(query as TracingRequest)
      .then((result) => {
        const tracing_result = {
          input_query: `${query.sql}`,
          executed_query: result.executed_query || "",
          timestamp: result.timestamp,
          num_rows_result: result.num_rows_result,
          result: result.result,
          cols: result.cols,
          trace_output: result.trace_output,
          summarized_trace_output: result.summarized_trace_output,
          profile_events_results: result.profile_events_results,
          profile_events_meta: result.profile_events_meta,
          profile_events_profile: result.profile_events_profile,
          error: result.error,
        };
        setRecentHistory(HISTORY_KEY, tracing_result);
        setQueryResultHistory((prevHistory) => [
          tracing_result,
          ...prevHistory,
        ]);
      });
  }

  function selectStorage(storage: string) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        storage: storage,
      };
    });
  }

  return (
    <div>
      <h2>Construct a ClickHouse Query</h2>
      <QueryEditor
        onQueryUpdate={(sql) => {
          updateQuerySql(sql);
        }}
      />
      <div style={executeActionsStyle}>
        <div>
          <CustomSelect
            value={query.storage || ""}
            onChange={selectStorage}
            name="storage"
            options={storages}
          />
        </div>
        <div style={{ display: "flex", alignItems: "center", gap: "1rem" }}>
          <label style={switchLabelStyle}>
            <Switch
              checked={checkedGatherProfileEvents}
              onChange={(evt) =>
                setCheckedGatherProfileEvents(evt.target.checked)
              }
            />
            Gather profile events
          </label>
          <ExecuteButton
            onClick={executeQuery}
            disabled={!query.storage || !query.sql}
          />
        </div>
      </div>
      <div style={{ marginTop: 24 }}>
        <h2>Query results</h2>
        <div style={{ marginBottom: 12 }}>
          <SegmentedControl
            size="xs"
            aria-label="Response format"
            value={showFormatted ? "formatted" : "raw"}
            onChange={(value) => setShowFormatted(value === "formatted")}
          >
            <SegmentedControl.Item key="formatted">Formatted</SegmentedControl.Item>
            <SegmentedControl.Item key="raw">Raw</SegmentedControl.Item>
          </SegmentedControl>
        </div>
        <Table
          headerData={["Response"]}
          rowData={queryResultHistory.map((queryResult) => [
            <Stack gap="xl">
              <QueryResultCopier
                rawInput={queryResult.trace_output || ""}
                jsonInput={JSON.stringify(queryResult)}
              />
              <Heading as="h3" style={{ fontSize: 16, fontWeight: 600 }}>Tracing Data</Heading>
              {props.resultDataPopulator(queryResult, showFormatted)}
              {queryResult.executed_query ? (
                <Disclosure>
                  <Disclosure.Title>
                    <Heading as="h3" style={{ fontSize: 16, fontWeight: 600 }}>Executed Query</Heading>
                  </Disclosure.Title>
                  <Disclosure.Content>
                    <CodeBlock>{queryResult.executed_query}</CodeBlock>
                  </Disclosure.Content>
                </Disclosure>
              ) : null}
              <Disclosure>
                <Disclosure.Title>
                  <Heading as="h3" style={{ fontSize: 16, fontWeight: 600 }}>Query Result</Heading>
                </Disclosure.Title>
                <Disclosure.Content>
                  <Table
                    headerData={
                      (queryResult.cols || []).map(([name, ty]) => <>{name} <small>({ty})</small></>)
                    }
                    rowData={queryResult.result || []}
                  />
                </Disclosure.Content>
              </Disclosure>
            </Stack>,
          ])}
          columnWidths={[1, 5]}
        />
      </div>
    </div>
  );
}

const executeActionsStyle = {
  display: "flex",
  justifyContent: "space-between",
  marginTop: 8,
};

const selectStyle = {
  marginRight: 8,
  height: 30,
};
export default QueryDisplay;

const switchLabelStyle = {
  display: "flex",
  alignItems: "center",
  gap: 8,
  cursor: "pointer",
};
