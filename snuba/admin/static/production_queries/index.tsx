import React, { useEffect, useState } from "react";
import Client from "SnubaAdmin/api_client";
import { Table } from "SnubaAdmin/table";
import {
  QueryResult,
  QueryResultColumnMeta,
  SnQLRequest,
} from "SnubaAdmin/production_queries/types";
import ExecuteButton from "SnubaAdmin/utils/execute_button";
import { executeActionsStyle } from "SnubaAdmin/production_queries/styles";
import { Button } from "@sentry/scraps/button";
import { Disclosure } from "@sentry/scraps/disclosure";
import { Stack } from "@sentry/scraps/layout";
import { Text } from "@sentry/scraps/text";
import { TextArea } from "@sentry/scraps/textarea";
import { CustomSelect, getParamFromStorage } from "SnubaAdmin/select";
import { CSV } from "SnubaAdmin/utils/CSV";
import { getRecentHistory, setRecentHistory } from "SnubaAdmin/query_history";
import QueryResultCopier from "SnubaAdmin/utils/query_result_copier";

const HISTORY_KEY = "production_queries";
function ProductionQueries(props: { api: Client }) {
  const [datasets, setDatasets] = useState<string[]>([]);
  const [allowedProjects, setAllowedProjects] = useState<string[]>([]);
  const [snql_query, setQuery] = useState<Partial<SnQLRequest>>({
    dataset: getParamFromStorage("dataset"),
  });
  const [queryResultHistory, setQueryResultHistory] = useState<QueryResult[]>(
    getRecentHistory(HISTORY_KEY)
  );

  useEffect(() => {
    props.api.getSnubaDatasetNames().then((res) => {
      setDatasets(res);
    });
  }, []);

  useEffect(() => {
    props.api.getAllowedProjects().then((res) => {
      setAllowedProjects(res);
    });
  }, []);

  function selectDataset(dataset: string) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        dataset,
      };
    });
  }

  function updateQuerySql(query: string) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        query,
      };
    });
  }

  function executeQuery() {
    return props.api
      .executeSnQLQuery(snql_query as SnQLRequest)
      .then((result) => {
        const result_columns = result.meta.map(
          (col: QueryResultColumnMeta) => col.name
        );
        const query_result: QueryResult = {
          input_query: snql_query.query,
          columns: result_columns,
          rows: result.data.map((obj: object) =>
            result_columns.map(
              (col_name: string) => obj[col_name as keyof typeof obj]
            )
          ),
          duration_ms: result.timing.duration_ms,
          quota_allowance: result.quota_allowance,
        };
        setRecentHistory(HISTORY_KEY, query_result);
        setQueryResultHistory((prevHistory) => [query_result, ...prevHistory]);
      });
  }

  return (
    <div>
      <form>
        <h2>Run a SnQL Query</h2>
        <ProjectsList projects={allowedProjects} />
        <div>
          <TextArea
            value={snql_query.query || ""}
            onChange={(evt) => updateQuerySql(evt.target.value)}
            placeholder="Write your query here"
            autosize
            rows={2}
            maxRows={8}
            data-testid="text-area-input"
          />
        </div>
        <div style={executeActionsStyle}>
          <div>
            <CustomSelect
              value={snql_query.dataset || ""}
              onChange={selectDataset}
              options={datasets}
              name="dataset"
            />
          </div>
          <div>
            <ExecuteButton
              onClick={executeQuery}
              disabled={
                snql_query.dataset == undefined || snql_query.query == undefined
              }
            />
          </div>
        </div>
      </form>
      <div>
        {queryResultHistory.length > 0 && (
          <>
            <h2>Query results</h2>
            <div>
              <div id="queryResultInfo">
                Execution Duration (ms): {queryResultHistory[0].duration_ms}
                {QueryResultQuotaAllowance({
                  queryResult: queryResultHistory[0],
                })}
              </div>
              <QueryResultCopier
                jsonInput={JSON.stringify(queryResultHistory[0])}
                csvInput={CSV.sheet([
                  queryResultHistory[0].columns,
                  ...queryResultHistory[0].rows,
                ])}
              />
              <div style={{ height: 16 }} />
              <Table
                headerData={queryResultHistory[0].columns}
                rowData={queryResultHistory[0].rows}
              />
            </div>
          </>
        )}
      </div>
      <div>
        {queryResultHistory.length > 1 && (
          <>
            <h2>Query History</h2>
            <Stack gap="md">
              {queryResultHistory.slice(1).map((queryResult, idx) => {
                return (
                  <Disclosure key={queryResultHistory.length - idx}>
                    <Disclosure.Title>{queryResult.input_query}</Disclosure.Title>
                    <Disclosure.Content>
                      <QueryResultHistoryItem queryResult={queryResult} />
                    </Disclosure.Content>
                  </Disclosure>
                );
              })}
            </Stack>
          </>
        )}
      </div>
    </div>
  );
}

function ProjectsList(props: { projects: string[] }) {
  const [opened, setOpened] = useState(false);

  return (
    <div style={{ marginBottom: 10 }}>
      <div style={{ marginBottom: 5 }}>
        <Button onClick={() => setOpened((o) => !o)}>
          {opened ? "Hide" : "View"} Allowed Projects
        </Button>
      </div>

      {opened && <Text as="p">{props.projects.join(", ")}</Text>}
    </div>
  );
}

function renderThrottleStatus(isThrottled: boolean, reasonHeader: string[]) {
  return isThrottled ? (
    <Text
      as="div"
      style={{ color: "darkorange", fontFamily: "Arial", fontSize: "medium" }}
    >
      Quota Allowance - Throttled <br />
      <ol>
        {reasonHeader.map((line, index) => (
          <li key={index}>{line}</li>
        ))}
      </ol>
    </Text>
  ) : (
    <Text as="div" style={{ color: "green", fontFamily: "Arial", fontSize: "medium" }}>
      Quota Allowance - Not throttled <br />
      SnQL Query executed with 10 threads.
    </Text>
  );
}

function renderPolicyDetails(props: { queryResult: QueryResult }) {
  return (
    <>
      {props.queryResult.quota_allowance &&
        Object.keys(props.queryResult.quota_allowance).map((policy, index) => {
          const { can_run, ...policyDetails } =
            props.queryResult.quota_allowance![policy]; // remove can_run from policyDetails
          const policyDetailsString = JSON.stringify(policyDetails);
          return (
            <React.Fragment key={index}>
              <Text as="div" size="sm">{policy}</Text>
              <Text as="div" size="sm">{policyDetailsString}</Text>
            </React.Fragment>
          );
        })}
    </>
  );
}

function QueryResultQuotaAllowance(props: { queryResult: QueryResult }) {
  const isThrottled: boolean =
    (props.queryResult.quota_allowance &&
      Object.values(props.queryResult.quota_allowance).some(
        (policy) => policy.max_threads < 10
      )) ||
    false;
  let reasonHeader: string[] = [];
  if (isThrottled) {
    props.queryResult.quota_allowance &&
      Object.keys(props.queryResult.quota_allowance).forEach((policyName) => {
        const policy = props.queryResult.quota_allowance![policyName];
        if (policy.max_threads < 10 && policy.explanation.reason != null) {
          reasonHeader.push(
            policyName +
            ": " +
            policy.explanation.reason +
            ". SnQL Query executed with " +
            policy.max_threads +
            " threads."
          );
        }
      });
  }
  return (
    <Disclosure>
      <Disclosure.Title>
        {renderThrottleStatus(isThrottled, reasonHeader)}
      </Disclosure.Title>
      <Disclosure.Content>{renderPolicyDetails(props)}</Disclosure.Content>
    </Disclosure>
  );
}

function QueryResultHistoryItem(props: { queryResult: QueryResult }) {
  return (
    <div>
      <div id="queryResultInfo">
        Execution Duration (ms): {props.queryResult.duration_ms}
        {QueryResultQuotaAllowance({ queryResult: props.queryResult })}
      </div>
      <QueryResultCopier
        jsonInput={JSON.stringify(props.queryResult)}
        csvInput={CSV.sheet([
          props.queryResult.columns,
          ...props.queryResult.rows,
        ])}
      />
      <div style={{ height: 16 }} />
      <Table
        headerData={props.queryResult.columns}
        rowData={props.queryResult.rows}
      />
    </div>
  );
}

export default ProductionQueries;
