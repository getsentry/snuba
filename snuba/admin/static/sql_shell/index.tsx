import React from "react";
import Client from "SnubaAdmin/api_client";
import SQLShell from "SnubaAdmin/sql_shell/shell";

interface ShellPageProps {
  api: Client;
}

// Fills the rest of the screen below the page header; the shell scrolls
// its own output. Short screens scroll the page past the minimum instead.
const shellWrapperStyle = {
  flex: 1,
  minHeight: 360,
  position: "relative" as const,
};

// The page's height comes from flex, which percentage heights can't use, so
// the shell is stretched over the wrapper instead.
const shellFillStyle = {
  position: "absolute" as const,
  inset: 0,
};

function SQLShellPage({ api }: ShellPageProps) {
  return (
    <div style={shellWrapperStyle}>
      <div style={shellFillStyle}>
        <SQLShell api={api} mode="tracing" />
      </div>
    </div>
  );
}

function SystemShellPage({ api }: ShellPageProps) {
  return (
    <div style={shellWrapperStyle}>
      <div style={shellFillStyle}>
        <SQLShell api={api} mode="system" />
      </div>
    </div>
  );
}

export default SQLShellPage;
export { SystemShellPage };
