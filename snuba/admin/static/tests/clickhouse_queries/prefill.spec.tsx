import React from "react";
import { it, expect, describe, jest, afterEach } from "@jest/globals";
import {
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import Client from "SnubaAdmin/api_client";
import ClickhouseQueries from "SnubaAdmin/clickhouse_queries";
import QueryDisplay from "SnubaAdmin/clickhouse_queries/query_display";
import { QueryHistoryEntry } from "SnubaAdmin/clickhouse_queries/query_history_entry";
import {
  ClickhouseNodeData,
  PredefinedQuery,
  QueryRequest,
  QueryResult,
} from "SnubaAdmin/clickhouse_queries/types";
import {
  buildSystemQueryUrl,
  parseHostPort,
  parseSystemQueryPrefill,
  splitHash,
} from "SnubaAdmin/clickhouse_queries/prefill";

jest.mock("SnubaAdmin/common/components/sql_editor");

// The values the selects have chosen.
function selected() {
  return screen
    .queryAllByTestId("select-value")
    .map((el) => el.getAttribute("data-value"));
}

async function findSelected(text: string) {
  await waitFor(() => expect(selected()).toContain(text));
}

describe("parseSystemQueryPrefill", () => {
  it("returns null without params", () => {
    expect(parseSystemQueryPrefill("#system-queries")).toBeNull();
    expect(parseSystemQueryPrefill("#system-queries?")).toBeNull();
  });

  it("decodes the query, storage and host", () => {
    const sql = "SELECT count() FROM system.parts WHERE table = 'a+b'";
    const hash =
      "#system-queries?query=" +
      encodeURIComponent(sql) +
      "&storage=errors&host=clickhouse-01%3A9000";
    expect(parseSystemQueryPrefill(hash)).toEqual({
      sql,
      storage: "errors",
      host: "clickhouse-01",
      port: 9000,
    });
  });

  it("defaults the host port to 8123", () => {
    expect(parseHostPort("clickhouse-01")).toEqual({
      host: "clickhouse-01",
      port: 8123,
    });
  });

  it("round-trips a link built from a query", () => {
    const sql = "SELECT 1 + 1\nFROM system.one WHERE x = 'a&b'";
    const url = buildSystemQueryUrl({
      sql,
      storage: "errors",
      host: "clickhouse-01:9000",
    });
    expect(url).not.toContain("+");
    expect(parseSystemQueryPrefill(new URL(url).hash)).toEqual({
      sql,
      storage: "errors",
      host: "clickhouse-01",
      port: 9000,
    });
  });

  it("splits the route from the params", () => {
    expect(splitHash("#system-queries?query=x").route).toBe("#system-queries");
    expect(splitHash("#system-queries").route).toBe("#system-queries");
  });
});

describe("QueryDisplay opened from a link", () => {
  global.ResizeObserver = require("resize-observer-polyfill");
  afterEach(() => {
    cleanup();
    window.location.hash = "";
    // Runs are saved to history; start each test without the last one's.
    localStorage.clear();
  });

  const nodes: [ClickhouseNodeData] = [
    {
      storage_name: "errors",
      local_table_name: "errors_local",
      local_nodes: [{ host: "clickhouse-01", port: 9000 }],
      dist_nodes: [],
      query_node: { host: "clickhouse-01", port: 9000 },
    },
  ];

  function renderWithHash(hash: string) {
    window.location.hash = hash;
    const api = {
      ...Client(),
      getClickhouseNodes: jest
        .fn<() => Promise<[ClickhouseNodeData]>>()
        .mockResolvedValue(nodes),
      executeSystemQuery: jest
        .fn<(req: QueryRequest) => Promise<QueryResult>>()
        .mockResolvedValue({
          input_query: "",
          timestamp: 0,
          column_names: ["x"],
          rows: [["1"]],
        } as QueryResult),
    };
    render(
      <QueryDisplay
        api={api}
        resultDataPopulator={() => <div />}
        predefinedQueryOptions={[]}
      />
    );
    return api;
  }

  it("fills the form, warns, and waits for the user to execute", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());

    expect(screen.getByTestId("prefill-warning")).toBeTruthy();
    expect(screen.getByTestId("SQLEditor").textContent).toBe("SELECT 1");
    await findSelected("clickhouse-01:9000");
    expect(
      screen.getByText("Execute Query").closest("button")?.disabled
    ).toBe(false);
    expect(api.executeSystemQuery).not.toBeCalled();
    // The params are dropped so a refresh doesn't re-apply them.
    expect(window.location.hash).toBe("#system-queries");
  });

  it("uses manual host entry for a host the storage doesn't list", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=other-host"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());

    await waitFor(() =>
      expect(screen.getByPlaceholderText("enter host or host:port...")).toBeTruthy()
    );
    expect(screen.getByDisplayValue("other-host:8123")).toBeTruthy();
  });

  it("picks up a link pasted while already on the page", async () => {
    window.location.hash = "#system-queries";
    const api = {
      ...Client(),
      getPredefinedQueryOptions: jest
        .fn<() => Promise<[PredefinedQuery]>>()
        .mockResolvedValue([{ name: "q", sql: "SELECT 1", description: "" }]),
      getClickhouseNodes: jest
        .fn<() => Promise<[ClickhouseNodeData]>>()
        .mockResolvedValue(nodes),
    };
    render(<ClickhouseQueries api={api} />);
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    expect(screen.queryByTestId("prefill-warning")).toBeNull();

    window.location.hash = "#system-queries?query=SELECT%202&storage=errors";
    window.dispatchEvent(new HashChangeEvent("hashchange"));

    expect(await screen.findByTestId("prefill-warning")).toBeTruthy();
    expect(screen.getByTestId("SQLEditor").textContent).toBe("SELECT 2");
  });

  it("flags a missing host and explains the disabled Execute", async () => {
    const api = renderWithHash("#system-queries?query=SELECT%201&storage=errors");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());

    const hint = "Select a host to run the query.";
    expect(screen.getAllByText(hint)).toHaveLength(1);
    expect(
      screen.getByText("Execute Query").closest("button")?.disabled
    ).toBe(true);

    fireEvent.pointerEnter(screen.getByTestId("execute-wrapper"));
    // The field hint plus the tooltip.
    await waitFor(() => expect(screen.getAllByText(hint)).toHaveLength(2));
  });

  it("drops the host cue once a host is set", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    expect(screen.queryByText("Select a host to run the query.")).toBeNull();
  });

  it("closes the editor after a run and reopens it with the query kept", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Execute Query"));
    await screen.findByText("1 row", { exact: false });
    expect(api.executeSystemQuery).toBeCalled();
    expect(screen.getByLabelText("Open editor")).toBeTruthy();
    // The editor is hidden; the storage and host selects stay in view.
    expect(screen.queryByTestId("SQLEditor")).not.toBeNull();
    expect(
      screen.queryAllByRole("textbox").filter((el) => el.dataset.testid === "SQLEditor")
    ).toHaveLength(0);
    // Where it will run stays in view; the closed bar shows the query.
    expect(selected()).toContain("clickhouse-01:9000");
    expect(
      within(screen.getByLabelText("Open editor")).getByText("SELECT 1")
    ).toBeTruthy();

    // Anywhere on the bar opens it, not just the button.
    fireEvent.click(
      within(screen.getByTestId("editor-panel")).getByText("SELECT 1", {
        selector: "code",
      })
    );
    expect(screen.getByTestId("SQLEditor").textContent).toBe("SELECT 1");
    expect(screen.queryByLabelText("Open editor")).toBeNull();
  });

  it("loads a past query back into the editor in its mode", async () => {
    const api = renderWithHash(
      "#system-queries?query=SYSTEM%20FLUSH%20LOGS&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Sudo mode"));
    fireEvent.click(screen.getByText("Execute Sudo Query"));
    await screen.findByText("1 row", { exact: false });

    // Change everything the past run set.
    fireEvent.click(screen.getByLabelText("Open editor"));
    fireEvent.change(screen.getByTestId("SQLEditor"), {
      target: { value: "SELECT 2" },
    });
    fireEvent.click(screen.getByText("User mode"));
    expect(screen.getByText("Execute Query")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Close editor"));

    expect(screen.getByLabelText("Copy JSON")).toBeTruthy();
    fireEvent.click(screen.getByLabelText("Re-run"));

    expect(screen.getByTestId("SQLEditor").textContent).toBe("SYSTEM FLUSH LOGS");
    expect(selected()).toContain("clickhouse-01:9000");
    // Nothing runs until the user executes it.
    expect(api.executeSystemQuery).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByText("Execute Sudo Query"));
    await waitFor(() => expect(api.executeSystemQuery).toHaveBeenCalledTimes(2));
    expect(api.executeSystemQuery.mock.calls[1][0]).toMatchObject({
      sql: "SYSTEM FLUSH LOGS",
      storage: "errors",
      host: "clickhouse-01",
      port: 9000,
      sudo: true,
    });
  });

  it("sends a revert window for a temporary sudo change", async () => {
    const api = renderWithHash(
      "#system-queries?query=SYSTEM%20STOP%20MERGES&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Sudo mode"));
    expect(screen.queryByLabelText("Revert reminder window")).toBeNull();
    fireEvent.click(screen.getByLabelText("Revert reminder"));
    // Checked, the checkbox's copy says what the field is for.
    expect(screen.getByLabelText("Remind me to revert after")).toBeTruthy();
    const revertAfter = screen.getByLabelText(
      "Revert reminder window"
    ) as HTMLInputElement;
    expect(revertAfter.value).toBe("1day");

    // A blank window can't run; unchecking the reminder is the way out.
    fireEvent.change(revertAfter, { target: { value: "  " } });
    expect(
      screen.getByText("Execute Sudo Query").closest("button")?.disabled
    ).toBe(true);
    expect(
      screen.getByText("Enter when to revert, or uncheck the reminder.")
    ).toBeTruthy();
    fireEvent.change(revertAfter, { target: { value: "4h" } });

    fireEvent.click(screen.getByText("Execute Sudo Query"));
    await waitFor(() => expect(api.executeSystemQuery).toBeCalled());
    expect(api.executeSystemQuery.mock.calls[0][0]).toMatchObject({
      sudo: true,
      revert_after: "4h",
    });
  });

  it("sends no revert window in user mode", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Sudo mode"));
    fireEvent.click(screen.getByLabelText("Revert reminder"));
    fireEvent.click(screen.getByText("User mode"));
    fireEvent.click(screen.getByText("Execute Query"));
    await waitFor(() => expect(api.executeSystemQuery).toBeCalled());
    expect(api.executeSystemQuery.mock.calls[0][0].revert_after).toBeUndefined();
  });

  it("sends no revert window once the reminder is unchecked", async () => {
    const api = renderWithHash(
      "#system-queries?query=SYSTEM%20STOP%20MERGES&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Sudo mode"));
    fireEvent.click(screen.getByLabelText("Revert reminder"));
    fireEvent.click(screen.getByLabelText("Remind me to revert after"));
    expect(screen.queryByLabelText("Revert reminder window")).toBeNull();
    expect(screen.getByLabelText("Revert reminder")).toBeTruthy();

    fireEvent.click(screen.getByText("Execute Sudo Query"));
    await waitFor(() => expect(api.executeSystemQuery).toBeCalled());
    expect(api.executeSystemQuery.mock.calls[0][0].revert_after).toBeUndefined();
  });

  it("loads an older past query in user mode with its typed host", async () => {
    localStorage.setItem(
      "clickhouse_queries.history",
      JSON.stringify([
        {
          input_query: "SELECT 1 (errors,other-host:8123)",
          timestamp: 1,
          column_names: ["x"],
          rows: [["1"]],
        },
      ])
    );
    const api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());

    fireEvent.click(screen.getByText("Sudo mode"));
    fireEvent.click(await screen.findByLabelText("Re-run"));

    expect(screen.getByTestId("SQLEditor").textContent).toBe("SELECT 1");
    expect(screen.getByDisplayValue("other-host:8123")).toBeTruthy();
    expect(screen.getByText("Execute Query")).toBeTruthy();
  });

  it("fills in the saved node", async () => {
    localStorage.setItem("select-host", "clickhouse-01:9000");
    const api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");
  });

  it("sends a storage that lists the linked node", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=transactions&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Execute Query"));
    await waitFor(() => expect(api.executeSystemQuery).toBeCalled());
    expect(api.executeSystemQuery.mock.calls[0][0]).toMatchObject({
      storage: "errors",
      host: "clickhouse-01",
      port: 9000,
    });
  });

  it("only asks for a storage with manual host entry", async () => {
    const api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    expect(screen.queryByText("Storage")).toBeNull();

    fireEvent.click(screen.getByText("Manual"));
    expect(screen.getByText("Storage")).toBeTruthy();
  });

  it("leaves the host empty for a link that doesn't name one", async () => {
    const api = renderWithHash("#system-queries?query=SELECT%201&storage=errors");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    expect(screen.getAllByText("Select a host to run the query.")).not.toHaveLength(0);
    expect(selected()).not.toContain("clickhouse-01:9000");
  });

  it("hides the error with the editor, and opens it for a failed run", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=clickhouse-01%3A9000"
    );
    api.executeSystemQuery.mockRejectedValue(new Error("Unknown table"));
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("Execute Query"));
    await screen.findByText("Unknown table");
    fireEvent.click(screen.getByLabelText("Close editor"));
    expect(screen.queryByText("Unknown table")).toBeNull();

    // Running again from the closed bar brings the editor back to show it.
    fireEvent.click(screen.getByText("Execute Query"));
    await waitFor(() => expect(screen.queryByLabelText("Open editor")).toBeNull());
    expect(screen.getByText("Unknown table")).toBeTruthy();
  });

  it("closes the editor with the X", async () => {
    const api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());

    fireEvent.click(screen.getByLabelText("Close editor"));
    expect(screen.getByLabelText("Open editor")).toBeTruthy();
    expect(api.executeSystemQuery).not.toBeCalled();
  });

  it("runs the query from beside the host while the editor is closed", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&storage=errors&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByLabelText("Close editor"));
    // Only the button beside the host is rendered.
    expect(screen.getAllByText("Execute Query")).toHaveLength(1);
    fireEvent.click(screen.getByText("Execute Query"));
    await screen.findByText("1 row", { exact: false });
    expect(api.executeSystemQuery).toBeCalled();
    expect(screen.getByLabelText("Open editor")).toBeTruthy();
  });

  it("picks hosts by storage, and remembers the mode", async () => {
    let api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    fireEvent.click(screen.getByText("By storage"));
    expect(screen.getByText("Storage")).toBeTruthy();
    expect(screen.getAllByText("Select a storage to run the query.")).not.toHaveLength(0);
    expect(localStorage.getItem("system-queries-by-storage")).toBe("true");

    cleanup();
    api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    expect(screen.getByText("Storage")).toBeTruthy();
  });

  it("keeps the node when switching to picking by storage", async () => {
    const api = renderWithHash(
      "#system-queries?query=SELECT%201&host=clickhouse-01%3A9000"
    );
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    await findSelected("clickhouse-01:9000");

    fireEvent.click(screen.getByText("By storage"));
    expect(selected()).toContain("errors");
    expect(selected()).toContain("clickhouse-01:9000");
  });

  it("shows no warning without params", async () => {
    const api = renderWithHash("#system-queries");
    await waitFor(() => expect(api.getClickhouseNodes).toBeCalled());
    expect(screen.queryByTestId("prefill-warning")).toBeNull();
  });
});

describe("QueryHistoryEntry", () => {
  afterEach(cleanup);

  it("copies a link that pre-fills the entry's query", () => {
    const writeText = jest.fn<(text: string) => Promise<void>>();
    Object.assign(window.navigator, { clipboard: { writeText } });
    render(
      <QueryHistoryEntry
        queryResult={
          {
            input_query: "SELECT 1 (errors,clickhouse-01:9000)",
            timestamp: 0,
            column_names: ["x"],
            rows: [["1"]],
          } as QueryResult
        }
        isLatest
        defaultExpanded={false}
        csv="x\n1"
        resultDataPopulator={() => <div />}
      />
    );

    fireEvent.click(screen.getByLabelText("Share query"));

    const url = writeText.mock.calls[0][0];
    expect(parseSystemQueryPrefill(new URL(url).hash)).toEqual({
      sql: "SELECT 1",
      storage: "errors",
      host: "clickhouse-01",
      port: 9000,
    });
  });

  it("copies the results as a table", () => {
    const writeText = jest
      .fn<(text: string) => Promise<void>>()
      .mockResolvedValue(undefined);
    Object.assign(window.navigator, { clipboard: { writeText } });
    render(
      <QueryHistoryEntry
        queryResult={
          {
            input_query: "SELECT 1 (errors,clickhouse-01:9000)",
            timestamp: 0,
            column_names: ["name", "value"],
            rows: [
              ["a", "1"],
              ["tab\there", "line\nbreak"],
              ["a|b", ""],
            ],
          } as unknown as QueryResult
        }
        isLatest
        defaultExpanded={false}
        csv=""
        resultDataPopulator={() => <div />}
      />
    );

    fireEvent.click(screen.getByLabelText("Copy as table"));
    expect(writeText).toBeCalledWith(
      "name\tvalue\na\t1\ntab here\tline break\na|b\t"
    );

    fireEvent.click(screen.getByLabelText("Copy as Markdown"));
    expect(writeText).toHaveBeenLastCalledWith(
      [
        "| name     | value      |",
        "| -------- | ---------- |",
        "| a        | 1          |",
        "| tab here | line break |",
        "| a\\|b     |            |",
      ].join("\n")
    );
  });

});
