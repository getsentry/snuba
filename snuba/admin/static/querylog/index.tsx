import React, { useState, useEffect } from "react";
import Client from "SnubaAdmin/api_client";
import { Table } from "SnubaAdmin/table";
import QueryDisplay from "SnubaAdmin/querylog/query_display";
import { COLORS } from "SnubaAdmin/theme";
import { parseQuerylogPrefill } from "SnubaAdmin/querylog/prefill";
import { QuerylogResult, PredefinedQuery } from "./types";

function QuerylogQueries(props: { api: Client }) {
  const [predefinedQueryOptions, setPredefinedQueryOptions] = useState<
    PredefinedQuery[]
  >([]);
  // Pasting a share link while already on this page only changes the hash,
  // which doesn't reload the page. Remount the form so it reads the new link.
  const [linkKey, setLinkKey] = useState(0);

  useEffect(() => {
    function onHashChange() {
      if (parseQuerylogPrefill(window.location.hash)) {
        setLinkKey((key) => key + 1);
      }
    }
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  useEffect(() => {
    props.api.getPredefinedQuerylogOptions().then((res) => {
      res.forEach(
        (queryOption) => (queryOption.sql = formatSQL(queryOption.sql))
      );
      setPredefinedQueryOptions(res);
    });
  }, []);

  function tablePopulator(queryResult: QuerylogResult) {
    return (
      <div style={resultsScrollStyle}>
        <Table
          headerData={queryResult.column_names}
          rowData={queryResult.rows.map((row) =>
            row.map((value, idx) => (
              <div key={idx} style={cellStyle}>
                {value}
              </div>
            ))
          )}
          customStyles={resultsTableStyles}
        />
      </div>
    );
  }

  function formatSQL(sql: string) {
    const formatted = sql
      .split("\n")
      .map((line) => line.substring(4, line.length))
      .join("\n");
    return formatted.trim();
  }

  return (
    <div>
      <QueryDisplay
        key={linkKey}
        api={props.api}
        resultDataPopulator={tablePopulator}
        predefinedQueryOptions={predefinedQueryOptions}
      />
    </div>
  );
}

// The querylog has dozens of columns, so the results scroll sideways in their
// own box. Only sideways: the page does the vertical scrolling. A scrolling
// box can't pin its header to the page, so the header row isn't sticky.
const resultsScrollStyle = {
  overflowX: "auto" as const,
  border: `1px solid ${COLORS.BORDER_GRAY}`,
  borderRadius: 8,
  marginBottom: 20,
};

const resultsTableStyles = {
  // The box draws the outline.
  // Columns take their content's width, up to cellStyle's cap.
  tableStyle: {
    border: "none",
    borderRadius: 0,
    marginBottom: 0,
    width: "max-content",
    minWidth: "100%",
  },
  headerStyle: {},
  thStyle: { whiteSpace: "nowrap" as const },
  tdStyle: {},
};

// Long values like request bodies wrap instead of making a huge column.
const cellStyle = { maxWidth: 480 };

const selectStyle = {
  marginBottom: 8,
  height: 30,
};

export default QuerylogQueries;
