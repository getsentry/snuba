import {
  EditorPanelLayout,
  resultsHeadingStyle,
} from "SnubaAdmin/editor_panel";
import React, { useState } from "react";
import Client from "SnubaAdmin/api_client";
import { COLORS } from "SnubaAdmin/theme";
import { Collapse } from "SnubaAdmin/collapse";
import { CSV } from "SnubaAdmin/utils/CSV";
import QueryEditor from "SnubaAdmin/query_editor";
import ExecuteButton from "SnubaAdmin/utils/execute_button";
import { getRecentHistory, setRecentHistory } from "SnubaAdmin/query_history";
import QueryResultCopier from "SnubaAdmin/utils/query_result_copier";
import {
  EnumOption,
  OutcomesQueryRequest,
  OutcomesQueryResult,
  PredefinedQuery,
} from "SnubaAdmin/outcomes_analyzer/types";

const HISTORY_KEY = "outcomes_analyzer";

function QueryDisplay(props: {
  api: Client;
  resultDataPopulator: (queryResult: OutcomesQueryResult) => React.JSX.Element;
  predefinedQueryOptions: Array<PredefinedQuery>;
  categoryOptions: Array<EnumOption>;
  outcomeOptions: Array<EnumOption>;
  enumOptionsError?: string | null;
}) {
  const [sql, setSql] = useState("");
  const [editorOpen, setEditorOpen] = useState(true);
  const [queryResultHistory, setQueryResultHistory] = useState<
    OutcomesQueryResult[]
  >(getRecentHistory(HISTORY_KEY));

  function convertResultsToCSV(queryResult: OutcomesQueryResult) {
    return CSV.sheet([queryResult.column_names, ...queryResult.rows]);
  }

  function executeQuery() {
    return props.api
      .executeOutcomesQuery({ sql } as OutcomesQueryRequest)
      .then((result) => {
        result.input_query = sql || "<Input Query>";
        setRecentHistory(HISTORY_KEY, result);
        setQueryResultHistory((prevHistory) => [result, ...prevHistory]);
      });
  }

  function renderResult(queryResult: OutcomesQueryResult, collapsed: boolean) {
    const body = (
      <>
        <QueryResultCopier
          jsonInput={JSON.stringify(queryResult)}
          csvInput={convertResultsToCSV(queryResult)}
        />
        {props.resultDataPopulator(queryResult)}
      </>
    );

    if (collapsed) {
      return (
        <Collapse text={queryResult.input_query}>{body}</Collapse>
      );
    }

    return (
      <div>
        <p>{queryResult.input_query}</p>
        {body}
      </div>
    );
  }

  return (
    <EditorPanelLayout
      title="Outcomes Investigation Query"
      open={editorOpen}
      onOpenChange={setEditorOpen}
      summary={<code>{sql || "(no query)"}</code>}
      editor={
        <>
      <p style={helpStyle}>
        Query <code>outcomes_hourly_dist</code> to investigate volume spikes by
        category, org, project, outcome, and reason. Prefer hourly over raw —
        it is orders of magnitude cheaper. Fill params from the controls below
        (category/outcome dropdowns, time range, numeric fields). The execute
        button shows when a query is running.
      </p>
      {props.enumOptionsError ? (
        <p style={errorStyle} role="alert">
          {props.enumOptionsError}
        </p>
      ) : null}
      <QueryEditor
        onQueryUpdate={setSql}
        predefinedQueryOptions={props.predefinedQueryOptions}
        categoryOptions={props.categoryOptions}
        outcomeOptions={props.outcomeOptions}
      />
      <div style={executeActionsStyle}>
        <ExecuteButton onClick={executeQuery} disabled={!sql} />
      </div>
        </>
      }
    >
      <div>
        <h2 style={resultsHeadingStyle}>Query results</h2>
        {queryResultHistory.map((queryResult, idx) => (
          <React.Fragment key={idx}>
            {renderResult(queryResult, idx > 0)}
          </React.Fragment>
        ))}
      </div>
    </EditorPanelLayout>
  );
}

const executeActionsStyle = {
  display: "flex",
  justifyContent: "flex-end",
  margin: "16px 0",
};

const helpStyle = {
  fontSize: 14,
  maxWidth: 900,
  lineHeight: 1.4,
};

const errorStyle = {
  ...helpStyle,
  color: COLORS.ERROR,
};

export default QueryDisplay;
