import React, { useEffect, useState } from "react";
import { ActionIcon, Button, Group, Tooltip } from "@mantine/core";
import { IconArrowBackUp } from "@tabler/icons-react";
import QueryResultCopier from "SnubaAdmin/utils/query_result_copier";
import { COLORS } from "SnubaAdmin/theme";

type HistoryResult = {
  timestamp?: number;
  column_names: unknown[];
  rows: unknown[][];
};

// One line per cell: tabs and newlines inside a value would split it in the
// copied formats, so they become spaces.
function cellText(value: unknown) {
  const text =
    value === null || value === undefined
      ? ""
      : typeof value === "object"
      ? JSON.stringify(value)
      : String(value);
  return text.replace(/[\t\r\n]+/g, " ");
}

function tableRows(queryResult: HistoryResult) {
  return [queryResult.column_names, ...queryResult.rows].map((row) =>
    row.map(cellText)
  );
}

// Tab-separated, which spreadsheets and docs paste as a table.
function toTsv(queryResult: HistoryResult) {
  return tableRows(queryResult)
    .map((row) => row.join("\t"))
    .join("\n");
}

// A Markdown table, padded so it also lines up as plain text. Pipes would
// end a cell early, so they're escaped.
function toMarkdown(queryResult: HistoryResult) {
  const [header, ...rows] = tableRows(queryResult).map((row) =>
    row.map((cell) => cell.replace(/\|/g, "\\|"))
  );
  // Markdown needs at least three dashes under each heading.
  const widths = header.map((name, col) =>
    Math.max(3, name.length, ...rows.map((row) => (row[col] ?? "").length))
  );
  const line = (row: string[]) =>
    `| ${widths
      .map((width, col) => (row[col] ?? "").padEnd(width))
      .join(" | ")} |`;
  return [
    line(header),
    line(widths.map((width) => "-".repeat(width))),
    ...rows.map(line),
  ].join("\n");
}

// A past query and its result, as a card that expands to show the result.
function QueryHistoryEntry<R extends HistoryResult>(props: {
  queryResult: R;
  sql: string;
  // Where the query ran, if it ran somewhere specific.
  storage?: string | null;
  host?: string | null;
  // A link that opens the page pre-filled with this query.
  shareUrl?: string;
  rawOutput?: string;
  isLatest: boolean;
  defaultExpanded: boolean;
  csv: string;
  resultDataPopulator: (queryResult: R) => React.JSX.Element;
  // Loads the query back into the editor.
  onRerun?: () => void;
}) {
  const { queryResult, isLatest, sql, storage, host } = props;
  const [expanded, setExpanded] = useState(props.defaultExpanded);
  // The full query is only shown on request, to keep results up top.
  const [sqlShown, setSqlShown] = useState(false);

  // A newer run takes over, so this one folds away to make room for it.
  useEffect(() => {
    if (!isLatest) {
      setExpanded(false);
    }
  }, [isLatest]);

  const rowCount = queryResult.rows.length;

  return (
    <div style={cardStyle}>
      <div
        role="button"
        tabIndex={0}
        aria-expanded={expanded}
        style={headerStyle}
        onClick={() => setExpanded((prev) => !prev)}
        onKeyDown={(evt) => {
          if (evt.key === "Enter" || evt.key === " ") {
            evt.preventDefault();
            setExpanded((prev) => !prev);
          }
        }}
      >
        <span style={chevronBoxStyle}>
          <span
            style={{
              ...chevronStyle,
              transform: expanded ? "rotate(45deg)" : "rotate(-45deg)",
            }}
          />
        </span>
        {isLatest && <span style={latestBadgeStyle}>Latest</span>}
        {storage && <span style={storageBadgeStyle}>{storage}</span>}
        {host && <span style={hostStyle}>{host}</span>}
        <span style={metaStyle}>
          {rowCount} {rowCount === 1 ? "row" : "rows"}
          {queryResult.timestamp
            ? ` · ${new Date(queryResult.timestamp * 1000).toLocaleTimeString()}`
            : ""}
        </span>
        {rowCount === 0 && <span style={emptyBadgeStyle}>No results</span>}
        {/* Showing the SQL or copying shouldn't toggle the entry. */}
        <Group
          spacing="xs"
          style={copierStyle}
          onClick={(evt) => evt.stopPropagation()}
        >
          <Button
            size="xs"
            variant="subtle"
            aria-expanded={sqlShown}
            onClick={() => setSqlShown((prev) => !prev)}
          >
            {sqlShown ? "Hide SQL" : "SQL"}
          </Button>
          {props.onRerun && (
            <Tooltip label="Re-run: load into the editor" withArrow>
              <ActionIcon
                variant="default"
                aria-label="Re-run"
                onClick={props.onRerun}
              >
                <IconArrowBackUp size={16} />
              </ActionIcon>
            </Tooltip>
          )}
          <QueryResultCopier
            tableInput={toTsv(queryResult)}
            markdownInput={toMarkdown(queryResult)}
            rawInput={props.rawOutput}
            jsonInput={JSON.stringify(queryResult)}
            csvInput={props.csv}
            linkInput={props.shareUrl}
            compact
          />
        </Group>
      </div>
      {sqlShown ? (
        <pre style={sqlStyle}>{sql}</pre>
      ) : (
        !expanded && (
          <div style={sqlPreviewStyle} title={sql}>
            {sql.replace(/\s+/g, " ")}
          </div>
        )
      )}
      {expanded && (
        <div style={resultsStyle}>
          {props.resultDataPopulator(queryResult)}
        </div>
      )}
    </div>
  );
}

const cardStyle = {
  backgroundColor: COLORS.PANEL_BG,
  border: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
  borderRadius: 8,
  marginBottom: 12,
  // Clips to the rounded corners. Unlike "hidden", "clip" doesn't stop the
  // result table's header from sticking.
  overflow: "clip",
};

const headerStyle = {
  display: "flex",
  alignItems: "center",
  flexWrap: "wrap" as const,
  gap: 8,
  padding: "8px 12px",
  cursor: "pointer",
  fontSize: 14,
  userSelect: "none" as const,
};

const chevronBoxStyle = {
  display: "inline-flex",
  alignItems: "center",
  justifyContent: "center",
  width: 14,
  height: 14,
};

// Drawn from two borders; points right when collapsed, down when expanded.
const chevronStyle = {
  width: 7,
  height: 7,
  borderRight: `2px solid ${COLORS.TEXT_DEFAULT}`,
  borderBottom: `2px solid ${COLORS.TEXT_DEFAULT}`,
  transition: "transform 150ms ease",
};

const badgeStyle = {
  fontSize: 12,
  fontWeight: 600,
  padding: "2px 8px",
  borderRadius: 4,
  whiteSpace: "nowrap" as const,
};

const latestBadgeStyle = {
  ...badgeStyle,
  color: COLORS.SNUBA_BLUE,
  backgroundColor: "rgba(31, 111, 235, 0.1)",
};

// Calls out an empty result, which is easy to miss in the row count.
const emptyBadgeStyle = {
  ...badgeStyle,
  color: COLORS.WARNING,
  backgroundColor: "rgba(179, 92, 0, 0.1)",
};

const storageBadgeStyle = {
  ...badgeStyle,
  color: COLORS.TEXT_DEFAULT,
  backgroundColor: COLORS.BG_GRAY_LIGHT,
};

const hostStyle = {
  fontFamily: "monospace",
  fontSize: 13,
  color: COLORS.TEXT_LIGHTER,
  overflow: "hidden",
  textOverflow: "ellipsis",
  whiteSpace: "nowrap" as const,
  minWidth: 0,
};

const metaStyle = {
  color: COLORS.TEXT_LIGHTER,
  whiteSpace: "nowrap" as const,
};

const copierStyle = {
  marginLeft: "auto",
  cursor: "default",
};

const sqlBase = {
  fontFamily: "monospace",
  fontSize: 13,
  lineHeight: 1.5,
  margin: 0,
  padding: "8px 12px",
  backgroundColor: COLORS.BG_GRAY_LIGHTER,
  borderTop: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
  color: COLORS.TEXT_DEFAULT,
};

const sqlStyle = {
  ...sqlBase,
  whiteSpace: "pre-wrap" as const,
  wordBreak: "break-word" as const,
  maxHeight: 240,
  overflowY: "auto" as const,
};

// One line, cut off with an ellipsis; the full query is in the tooltip.
const sqlPreviewStyle = {
  ...sqlBase,
  whiteSpace: "nowrap" as const,
  overflow: "hidden",
  textOverflow: "ellipsis",
  color: COLORS.TEXT_LIGHTER,
};

const resultsStyle = {
  padding: "12px 12px 0",
  borderTop: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
};

export { QueryHistoryEntry };
