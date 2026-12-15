import { Alert } from "@sentry/scraps/alert";
import { Badge } from "@sentry/scraps/badge";
import { Checkbox } from "@sentry/scraps/checkbox";
import React, { useEffect, useMemo, useRef, useState } from "react";
import { Input } from "@sentry/scraps/input";
import Client from "SnubaAdmin/api_client";
import QueryEditor from "SnubaAdmin/query_editor";
import ExecuteButton from "SnubaAdmin/utils/execute_button";
import { ThemeProvider, useTheme } from "@emotion/react";
import { Button } from "@sentry/scraps/button";
import { SegmentedControl } from "@sentry/scraps/segmentedControl";
import { Text } from "@sentry/scraps/text";
import { Tooltip } from "@sentry/scraps/tooltip";
import { IconClose } from "@sentry/icons/close";
import { IconDelete } from "@sentry/icons/delete";
import { IconEdit } from "@sentry/icons/edit";
import { IconInfo } from "@sentry/icons/info";
import {
  clearRecentHistory,
  getRecentHistory,
  setRecentHistory,
} from "SnubaAdmin/query_history";
import { COLORS, SECTION_HEADING_STYLE } from "SnubaAdmin/theme";
import { PrefillWarning } from "SnubaAdmin/editor_panel";
import { CustomSelect, getParamFromStorage } from "SnubaAdmin/select";
import {
  NodeOption,
  getAllNodes,
  getErrorDomElement,
  getHostsForStorage,
  getStorageOptions,
  nodeMatchesSearch,
  nodeSearchMatch,
  nodeSelectItem,
  rankNodes,
  storageForNode,
} from "SnubaAdmin/utils/clickhouse_node_utils";
import {
  QueryHistoryEntry,
  parseInputQuery,
} from "SnubaAdmin/clickhouse_queries/query_history_entry";
import {
  clearHashParams,
  parseHostPort,
  parseSystemQueryPrefill,
} from "SnubaAdmin/clickhouse_queries/prefill";

import {
  ClickhouseNodeData,
  QueryRequest,
  QueryResult,
  PredefinedQuery,
} from "SnubaAdmin/clickhouse_queries/types";

type QueryState = Partial<QueryRequest>;

const HISTORY_KEY = "clickhouse_queries";
// Whether hosts are picked by storage, as before the node search.
const BY_STORAGE_KEY = "system-queries-by-storage";
// What a temporary sudo change's revert window starts as.
const DEFAULT_REVERT_AFTER = "1day";

function getSavedByStorage(): boolean {
  try {
    return localStorage.getItem(BY_STORAGE_KEY) === "true";
  } catch {
    return false;
  }
}

function saveByStorage(value: boolean) {
  try {
    localStorage.setItem(BY_STORAGE_KEY, String(value));
  } catch {
    // Not remembering the mode is fine.
  }
}

// The storage's first node, to have a host ready as soon as a storage is
// picked.
function firstHost(nodeData: ClickhouseNodeData[], storage?: string) {
  const [first] = getHostsForStorage(nodeData, storage);
  return first ? parseHostPort(first.value) : {};
}

// What picking a node sets on the query: the node, and a storage that lists
// it so the backend can find its cluster.
function queryForNode(node: NodeOption, preferredStorage?: string) {
  return {
    ...parseHostPort(node.value),
    storage: storageForNode(node, preferredStorage),
  };
}

function QueryDisplay(props: {
  api: Client;
  resultDataPopulator: (queryResult: QueryResult) => React.JSX.Element;
  predefinedQueryOptions: Array<PredefinedQuery>;
}) {
  // A link may pre-fill the query, storage and host (see prefill.tsx).
  const theme = useTheme();
  const sudoTheme = useMemo(() => {
    const { chonky } = theme.tokens.interactive;
    return {
      ...theme,
      tokens: {
        ...theme.tokens,
        interactive: {
          ...theme.tokens.interactive,
          chonky: {
            ...chonky,
            embossed: { ...chonky.embossed, accent: chonky.embossed.danger },
          },
        },
      },
    };
  }, [theme]);
  const [prefill] = useState(() =>
    parseSystemQueryPrefill(window.location.hash)
  );
  const [prefillWarningOpen, setPrefillWarningOpen] = useState(
    prefill !== null
  );
  const [nodeData, setNodeData] = useState<ClickhouseNodeData[]>([]);
  const nodeOptions = useMemo(() => getAllNodes(nodeData), [nodeData]);
  // The host is filled in once the nodes arrive, so until then it isn't
  // flagged as missing.
  const [nodesLoaded, setNodesLoaded] = useState(false);
  const [manualHostInput, setManualHostInput] = useState<string>("");
  const [byStorage, setByStorage] = useState(getSavedByStorage);
  const [query, setQuery] = useState<QueryState>({
    storage: prefill?.storage ?? getParamFromStorage("storage"),
    host: prefill?.host,
    port: prefill?.port,
  });
  const [queryResultHistory, setQueryResultHistory] = useState<QueryResult[]>(
    getRecentHistory(HISTORY_KEY)
  );
  // Only a result the user just ran opens automatically; saved history loads
  // collapsed.
  const [justRan, setJustRan] = useState<QueryResult | null>(null);
  // The editor closes after a successful run to make room for the results.
  // Closed, the panel sticks to the top so it can be reopened, or the query
  // run again from beside the storage and host, from anywhere in them.
  const [editorOpen, setEditorOpen] = useState(true);
  // The query editor puts its predefined query picker here, beside Close.
  const [predefinedQuerySlot, setPredefinedQuerySlot] =
    useState<HTMLDivElement | null>(null);
  // A past query to load back into the editor; a new object each time, so
  // loading the same one twice still replaces edits made since.
  const [replaceQuery, setReplaceQuery] = useState<{ sql: string }>();
  const editorPanelRef = useRef<HTMLDivElement>(null);

  const [queryError, setQueryError] = useState<Error | null>(null);

  // this is used to collapse the stack trace in error messages
  const [collapseOpened, setCollapseOpened] = useState(false);

  useEffect(() => {
    if (prefill) {
      clearHashParams();
    }
    props.api.getClickhouseNodes().then((res) => {
      setNodeData(res);
      setNodesLoaded(true);
      const nodes = getAllNodes(res);
      // A linked host no storage knows about can only be shown (and checked)
      // via manual host entry.
      if (prefill?.host) {
        const hostPort = `${prefill.host}:${prefill.port}`;
        const node = nodes.find((option) => option.value === hostPort);
        if (node) {
          setQuery((prevQuery) => ({
            ...prevQuery,
            ...queryForNode(node, prefill.storage),
          }));
        } else {
          setManualHostInput(hostPort);
          setClusterlessHost(true);
        }
      } else if (!prefill) {
        // The node picked last time (the host select saves it).
        const saved = getParamFromStorage("host");
        const node = nodes.find((option) => option.value === saved);
        if (node) {
          setQuery((prevQuery) => ({
            ...prevQuery,
            ...queryForNode(node, prevQuery.storage),
          }));
        }
      }
    });
  }, []);

  // For picking hosts by storage, and for manual host entry, where the
  // storage picks the cluster whose credentials are used.
  function selectStorage(storage: string) {
    setQuery((prevQuery) => {
      if (prevQuery.clusterless) {
        // A typed host isn't replaced; it's up to the user.
        return { ...prevQuery, storage };
      }
      const { host, port, ...rest } = prevQuery;
      return { ...rest, storage, ...firstHost(nodeData, storage) };
    });
  }

  function setHostEntry(value: string) {
    setClusterlessHost(value === "manual");
    if (value !== "manual") {
      setByStorage(value === "storage");
      saveByStorage(value === "storage");
    }
  }

  // A host picked from the storage's own list keeps that storage.
  function selectStorageHost(hostPort: string) {
    setQuery((prevQuery) => ({ ...prevQuery, ...parseHostPort(hostPort) }));
  }

  function setSudo(value: boolean) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        sudo: value,
      };
    });
  }

  function setTemporary(value: boolean) {
    setQuery((prevQuery) => ({
      ...prevQuery,
      revert_after: value ? DEFAULT_REVERT_AFTER : undefined,
    }));
  }

  function setRevertAfter(value: string) {
    setQuery((prevQuery) => ({ ...prevQuery, revert_after: value }));
  }

  function setClusterlessHost(value: boolean) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        clusterless: value,
      };
    });
  }

  function selectHostIp(hostStringIP: string) {
    // Manual entry accepts "host" or "host:port". The raw text is kept in its
    // own state so a half-typed port ("host:9") is not clobbered by the split.
    setManualHostInput(hostStringIP);
    // Without a port we default to ClickHouse HTTP, not the old native port.
    const { host, port } = parseHostPort(hostStringIP);

    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        host,
        port,
      };
    });
  }

  function selectNode(hostPort: string) {
    const node = nodeOptions.find((option) => option.value === hostPort);
    if (!node) {
      return;
    }
    setQuery((prevQuery) => ({
      ...prevQuery,
      ...queryForNode(node, prevQuery.storage),
    }));
  }

  function updateQuerySql(sql: string) {
    setQuery((prevQuery) => {
      return {
        ...prevQuery,
        sql,
      };
    });
  }

  function executeQuery() {
    // Only sudo changes are reverted, so a user mode query never sends it.
    const request = (
      query.sudo ? query : { ...query, revert_after: undefined }
    ) as QueryRequest;
    return props.api
      .executeSystemQuery(request)
      .then((result) => {
        result.request = { ...request };
        setQueryError(null);  // clear any previous error
        result.input_query = `${query.sql} (${query.storage},${query.host}:${query.port})`;
        // The server doesn't timestamp results; record when this one ran.
        result.timestamp = Math.floor(Date.now() / 1000);
        setRecentHistory(HISTORY_KEY, result);
        setQueryResultHistory((prevHistory) => [result, ...prevHistory]);
        setJustRan(result);
        setEditorOpen(false);
      });
  }

  // Puts a past query, its target and its mode back into the editor to
  // review and run again.
  function loadQuery(queryResult: QueryResult) {
    const parsed = parseInputQuery(queryResult.input_query);
    const request = queryResult.request;
    const sql = request?.sql ?? parsed.sql;
    const storage = request?.storage ?? parsed.storage ?? undefined;
    const target = request ?? (parsed.host ? parseHostPort(parsed.host) : null);
    const hostPort = target ? `${target.host}:${target.port}` : "";
    // Older results don't say how the host was entered; one no storage knows
    // about can only have been typed.
    const clusterless =
      request?.clusterless ??
      (target !== null &&
        !nodeOptions.some((option) => option.value === hostPort));
    if (clusterless) {
      setManualHostInput(hostPort);
    }
    setQuery({
      storage,
      host: target?.host,
      port: target?.port,
      sql,
      // Older results didn't record the mode, so they load in user mode.
      sudo: request?.sudo ?? false,
      clusterless,
      revert_after: request?.revert_after,
    });
    setReplaceQuery({ sql });
    setQueryError(null);
    setEditorOpen(true);
  }

  useEffect(() => {
    if (replaceQuery) {
      editorPanelRef.current?.scrollIntoView?.({ block: "start" });
    }
  }, [replaceQuery]);

  function clearResults() {
    clearRecentHistory(HISTORY_KEY);
    setQueryResultHistory([]);
    setJustRan(null);
  }

  function handleQueryError(error: Error) {
    setQueryError(error);
    // Errors only show in the editor, so a failed run from the closed bar
    // opens it.
    setEditorOpen(true);
  }

  function convertResultsToCSV(queryResult: QueryResult) {
    let output = queryResult.column_names.join(",");
    for (const row of queryResult.rows) {
      const escaped = row.map((v) =>
        typeof v == "string" && v.includes(",") ? '"' + v + '"' : v
      );
      output = output + "\n" + escaped.join(",");
    }
    return output;
  }

  // The first thing still needed before the query can run, if any. It's
  // flagged on its field and explains why Execute is disabled.
  // Searching nodes also sets the node's storage, so only the other ways of
  // picking a host ask for one.
  // Unchecked, there's no revert window; checked, it may still be empty.
  const isTemporary = query.revert_after !== undefined;
  const missing =
    (query.clusterless || byStorage) && !query.storage
      ? "storage"
      : !query.host || !query.port
      ? "host"
      : !query.storage
      ? "storage"
    : !query.sql
    ? "query"
    : query.sudo && query.revert_after?.trim() === ""
    ? "revertAfter"
    : null;
  const missingHint = {
    storage: "Select a storage to run the query.",
    host: query.clusterless
      ? "Enter a host to run the query."
      : "Select a host to run the query.",
    query: "Write or pick a query to run.",
    revertAfter: "Enter when to revert, or uncheck the reminder.",
  };
  // What to flag on the page; Execute stays disabled either way.
  const flagged = nodesLoaded ? missing : null;

  const errorElement = getErrorDomElement(
    queryError,
    collapseOpened,
    setCollapseOpened
  );

  // Sits beside storage and host while the editor is closed, and at the
  // bottom of the editor while it's open.
  const executeControl = (
    // A disabled button gets no hover events, so the tooltip hangs off a
    // wrapper.
    <Tooltip title={flagged ? missingHint[flagged] : ""} disabled={!flagged}>
      <div data-testid="execute-wrapper">
        <ExecuteButton
          label={query.sudo ? "Execute Sudo Query" : undefined}
          variant={query.sudo ? "danger" : "primary"}
          onError={handleQueryError}
          onClick={executeQuery}
          disabled={missing !== null}
        />
      </div>
    </Tooltip>
  );

  return (
    <div>
      <div
        ref={editorPanelRef}
        style={editorOpen ? editorPanelStyle : stickyEditorPanelStyle}
        data-testid="editor-panel"
      >
        {/* Storage and host stay in view while the editor is closed. */}
        <div style={targetPanelStyle}>
          {prefill && prefillWarningOpen && (
            <PrefillWarning onClose={() => setPrefillWarningOpen(false)}>
              Storage: <code>{prefill.storage ?? "(not set)"}</code>
              {" · "}
              Host:{" "}
              <code>
                {prefill.host ? `${prefill.host}:${prefill.port}` : "(not set)"}
              </code>
            </PrefillWarning>
          )}
          <div style={targetRowStyle}>
            {(query.clusterless || byStorage) && (
              <div style={targetFieldStyle}>
                <Text as="div" size="md" bold>
                  Storage
                </Text>
                <div style={flagged === "storage" ? needsInputStyle : undefined}>
                  <CustomSelect
                    value={query.storage || ""}
                    onChange={selectStorage}
                    name="storage"
                    options={getStorageOptions(nodeData, query.storage)}
                  />
                </div>
                {flagged === "storage" && (
                  <p style={needsInputHintStyle}>{missingHint.storage}</p>
                )}
              </div>
            )}
            <div style={hostFieldStyle}>
              {/* The manual-entry rules live in a tooltip so they don't
                  make the row taller. */}
              <Text as="div" size="md" bold style={hostLabelStyle}>
                Host
                {query.clusterless && (
                  <Tooltip
                    title="Must be a known cluster node or listed in admin.copy_tables_allowed_target_hosts. Defaults to port 8123."
                    maxWidth={280}
                  >
                    <span aria-label="Manual host rules" style={hostInfoStyle}>
                      <IconInfo size="xs" />
                    </span>
                  </Tooltip>
                )}
              </Text>
              {query.clusterless ? (
                <>
                  <Input
                    style={flagged === "host" ? needsInputStyle : undefined}
                    id="clusterless"
                    value={manualHostInput}
                    onChange={(evt) => selectHostIp(evt.target.value)}
                    name="host"
                    placeholder="enter host or host:port..."
                    type="text"
                  />
                  {flagged === "host" && (
                    <p style={needsInputHintStyle}>{missingHint.host}</p>
                  )}
                </>
              ) : (
                <>
                  <div style={flagged === "host" ? needsInputStyle : undefined}>
                    {byStorage ? (
                      <CustomSelect
                        disabled={!query.storage}
                        value={
                          query.host && query.port
                            ? `${query.host}:${query.port}`
                            : ""
                        }
                        onChange={selectStorageHost}
                        name="host"
                        options={getHostsForStorage(nodeData, query.storage)}
                      />
                    ) : (
                      <CustomSelect
                        value={
                          query.host && query.port
                            ? `${query.host}:${query.port}`
                            : ""
                        }
                        onChange={selectNode}
                        name="host"
                        options={nodeOptions.map(nodeSelectItem)}
                        filter={(search, item) =>
                          nodeMatchesSearch(search, item.value)
                        }
                        highlight={(search, value) =>
                          nodeSearchMatch(search, value)?.indexes ?? null
                        }
                        sortOptions={(search) =>
                          rankNodes(search, nodeOptions).map(nodeSelectItem)
                        }
                      />
                    )}
                  </div>
                  {flagged === "host" && (
                    <p style={needsInputHintStyle}>{missingHint.host}</p>
                  )}
                </>
              )}
            </div>
            <div style={fixedFieldStyle}>
              <Text as="div" size="md" bold>
                Host entry
              </Text>
              <SegmentedControl
                value={
                  query.clusterless ? "manual" : byStorage ? "storage" : "search"
                }
                onChange={setHostEntry}
              >
                <SegmentedControl.Item key="search">Search nodes</SegmentedControl.Item>
                <SegmentedControl.Item key="storage">By storage</SegmentedControl.Item>
                <SegmentedControl.Item key="manual">Manual</SegmentedControl.Item>
              </SegmentedControl>
            </div>
            {!editorOpen && (
              <div style={fixedFieldStyle}>
                {/* An empty label lines the button up with the selects. */}
                <Text as="div" size="md" bold aria-hidden>
                  &nbsp;
                </Text>
                {executeControl}
              </div>
            )}
          </div>
        </div>
        {!editorOpen && (
          // The whole bar opens the editor. The icon inside is only a span,
          // since a real button can't be nested in another.
          <button
            type="button"
            className="editor-closed-bar"
            onClick={() => setEditorOpen(true)}
            aria-label="Open editor"
            style={editorClosedBarStyle}
          >
            <Text size="md" style={editorSummaryStyle}>
              {query.sudo && (
                <Badge variant="danger" style={{ marginRight: 8 }}>
                  Sudo
                </Badge>
              )}
              <code>{query.sql || "(no query)"}</code>
            </Text>
            {/* Where the editor's Close button sits, so opening and closing
                are in the same place. */}
            <Tooltip title="Open editor">
              <span
                style={{
                  ...openEditorIconStyle,
                  color: theme.tokens.interactive.chonky.embossed.accent.content,
                  backgroundColor:
                    theme.tokens.interactive.chonky.embossed.accent.background,
                  borderRadius: theme.radius.md,
                }}
              >
                <IconEdit size="sm" />
              </span>
            </Tooltip>
          </button>
        )}
        {/* Hidden rather than unmounted, so the editor keeps its state. */}
        <form style={editorOpen ? editorFormStyle : { display: "none" }}>
          <div style={editorTitleRowStyle}>
            <h2 style={{ ...SECTION_HEADING_STYLE, margin: 0 }}>
              Construct a ClickHouse System Query
            </h2>
            <div style={editorTitleActionsStyle}>
              {/* What each mode allows is on hover, to keep the row short. */}
              <Tooltip
                maxWidth={320}
                title={
                  query.sudo
                    ? "Sudo only runs SYSTEM, ALTER, OPTIMIZE and DROP statements. It needs the sudo role, and every sudo query is audit-logged with a notification."
                    : "SELECT, SHOW and DESCRIBE. SELECTs may only read system tables."
                }
              >
                <div data-testid="mode-toggle">
                  {/* Sudo can change data, so its selected mode is red: the
                      control's primary colours become the danger ones. */}
                  <ThemeProvider theme={query.sudo ? sudoTheme : theme}>
                    <SegmentedControl
                      size="xs"
                      value={query.sudo ? "sudo" : "user"}
                      onChange={(value) => setSudo(value === "sudo")}
                      priority={query.sudo ? "primary" : "default"}
                    >
                      <SegmentedControl.Item key="user">User mode</SegmentedControl.Item>
                      <SegmentedControl.Item key="sudo">Sudo mode</SegmentedControl.Item>
                    </SegmentedControl>
                  </ThemeProvider>
                </div>
              </Tooltip>
              <div ref={setPredefinedQuerySlot} />
              <Button
                size="xs"
                icon={<IconClose size="xs" />}
                aria-label="Close editor"
                onClick={() => setEditorOpen(false)}
              >
                Close
              </Button>
            </div>
          </div>
          {/* Sudo can change data, so say so above the query, like Sentry's
              warnings before destructive actions. */}
          {query.sudo && (
            <div style={blockStyle}>
              <Alert variant="danger">
                Sudo mode can change data. It runs SYSTEM, ALTER, OPTIMIZE and
                DROP statements, and every query is audit-logged with a
                notification.
              </Alert>
            </div>
          )}
          <div style={blockStyle}>
            <QueryEditor
              onQueryUpdate={(sql) => {
                updateQuerySql(sql);
              }}
              predefinedQueryOptions={props.predefinedQueryOptions}
              initialQuery={prefill?.sql}
              predefinedQuerySlot={predefinedQuerySlot}
              replaceQuery={replaceQuery}
            />
          </div>
          <div style={blockStyle}>
            {/* The error sits beside Execute, so it never moves the button. */}
            <div style={executeActionsStyle}>
              <div style={errorSlotStyle}>{editorOpen && errorElement}</div>
              {/* Beside Execute, where it's seen right before a sudo run. */}
              {query.sudo && (
                <div style={revertReminderStyle}>
                  <div style={revertRowStyle}>
                    <label style={revertLabelStyle}>
                      <Checkbox
                        checked={isTemporary}
                        onChange={(evt) => setTemporary(evt.target.checked)}
                      />
                      {isTemporary ? "Remind me to revert after" : "Revert reminder"}
                    </label>
                    {isTemporary && (
                      <Input
                        aria-label="Revert reminder window"
                        style={{
                          ...revertInputStyle,
                          ...(flagged === "revertAfter" ? needsInputStyle : {}),
                        }}
                        value={query.revert_after}
                        onChange={(evt) => setRevertAfter(evt.target.value)}
                        name="revert_after"
                        placeholder="e.g. 1day, 4h"
                        type="text"
                      />
                    )}
                  </div>
                  {flagged === "revertAfter" && (
                    <p style={needsInputHintStyle}>{missingHint.revertAfter}</p>
                  )}
                </div>
              )}
              {editorOpen && executeControl}
            </div>
          </div>
        </form>
      </div>
      <div>
        <div style={resultsHeadingRowStyle}>
          <h2 style={resultsHeadingStyle}>Query results</h2>
          <Button
            size="xs"
            variant="transparent"
            aria-label="Clear saved results"
            tooltipProps={{ title: "Clear saved results" }}
            icon={<IconDelete size="sm" variant="danger" />}
            disabled={queryResultHistory.length === 0}
            onClick={clearResults}
          />
        </div>
        {queryResultHistory.map((queryResult, idx) => (
          <QueryHistoryEntry
            // Entries shift down as new results arrive, so key on when they
            // ran; older saved entries have no timestamp, so fall back to the
            // position for those.
            key={`${queryResult.timestamp ?? `#${idx}`}-${queryResult.input_query}`}
            queryResult={queryResult}
            isLatest={idx === 0}
            defaultExpanded={queryResult === justRan}
            csv={convertResultsToCSV(queryResult)}
            resultDataPopulator={props.resultDataPopulator}
            onRerun={() => loadQuery(queryResult)}
          />
        ))}
      </div>
    </div>
  );
}

// Spaces out the target, query and execute rows.
const blockStyle = {
  marginBottom: 16,
};

// Above the editor, so it shows whether the editor is open or closed.
const targetPanelStyle = {
  padding: "12px 16px",
  borderBottom: `1px solid ${COLORS.BORDER_GRAY}`,
};

const targetRowStyle = {
  display: "flex",
  flexWrap: "wrap" as const,
  gap: 16,
};

// Storage and host shrink before the row wraps, so it stays one line.
const targetFieldStyle = {
  flex: "1 1 12em",
  maxWidth: "20em",
  display: "flex",
  flexDirection: "column" as const,
  gap: 4,
};

// Host names in the fleet run long, and node labels add the port and role,
// so the host field gets more room than storage before it shrinks.
const hostFieldStyle = {
  ...targetFieldStyle,
  flex: "2 1 24em",
  maxWidth: "36em",
};

// The host entry toggle and Execute keep their natural width.
const fixedFieldStyle = {
  ...targetFieldStyle,
  flex: "none",
  maxWidth: "none",
};

// Marks the field the user needs to fill in next.
const needsInputStyle = {
  outline: `2px solid ${COLORS.WARNING}`,
  outlineOffset: 1,
  borderRadius: 4,
};

const needsInputHintStyle = {
  fontSize: "0.85em",
  color: COLORS.WARNING,
  margin: 0,
};

// Sits between the error and Execute, keeping its own width.
const revertReminderStyle = {
  flex: "none",
  display: "flex",
  flexDirection: "column" as const,
  gap: 4,
};

// As tall as Execute, so the checkbox lines up with the button's label.
const revertRowStyle = {
  display: "flex",
  alignItems: "center",
  gap: 12,
  minHeight: 36,
};

const revertLabelStyle = {
  display: "flex",
  alignItems: "center",
  gap: 8,
  whiteSpace: "nowrap" as const,
};

const revertInputStyle = {
  width: "8em",
};

// Separates the results from the form above.
const resultsHeadingRowStyle = {
  display: "flex",
  alignItems: "center",
  gap: 8,
  marginTop: 32,
  marginBottom: 12,
};

const resultsHeadingStyle = {
  ...SECTION_HEADING_STYLE,
  margin: 0,
};

const editorPanelStyle = {
  backgroundColor: COLORS.PANEL_BG,
  border: `1px solid ${COLORS.BORDER_GRAY}`,
  borderRadius: 4,
  boxShadow: "0 2px 6px rgba(0, 0, 0, 0.08)",
};

// Closed, the panel is a short bar, so it sticks to the top of the page's
// scroll area to run or reopen from anywhere in the results. Open, it's
// tall enough to cover them, so it scrolls with the page.
const stickyEditorPanelStyle = {
  ...editorPanelStyle,
  position: "sticky" as const,
  top: 0,
  zIndex: 10,
};

const editorFormStyle = {
  padding: "12px 16px 0",
};

const editorTitleRowStyle = {
  display: "flex",
  justifyContent: "space-between",
  alignItems: "center",
  marginBottom: 12,
};

const editorTitleActionsStyle = {
  display: "flex",
  alignItems: "center",
  gap: 16,
};

const editorClosedBarStyle = {
  display: "flex",
  border: "none",
  background: "none",
  font: "inherit",
  textAlign: "left" as const,
  cursor: "pointer",
  width: "100%",
  borderRadius: 4,
  alignItems: "center",
  gap: 12,
  padding: "8px 16px",
};

// Looks like a small filled icon button. A real button can't be nested in the bar.
const openEditorIconStyle = {
  display: "inline-flex",
  alignItems: "center",
  justifyContent: "center",
  flexShrink: 0,
  width: 28,
  height: 28,
};

// One line, so the closed bar stays short whatever the query.
const editorSummaryStyle = {
  // Fills the bar, pushing the open icon to the right end.
  flex: 1,
  minWidth: 0,
  overflow: "hidden",
  textOverflow: "ellipsis",
  whiteSpace: "nowrap" as const,
  color: COLORS.TEXT_LIGHTER,
};

// Takes the space between the mode toggle and Execute.

const hostLabelStyle = {
  display: "flex",
  alignItems: "center",
  gap: 4,
};

const hostInfoStyle = {
  display: "inline-flex",
  color: COLORS.TEXT_LIGHTER,
  cursor: "help",
};

// Execute stays top right, however tall the error beside it gets.
const executeActionsStyle = {
  display: "flex",
  alignItems: "flex-start",
  gap: 16,
};

const errorSlotStyle = {
  flex: 1,
  minWidth: 0,
};

export default QueryDisplay;
