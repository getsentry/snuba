import { IconCode } from "@sentry/icons/code";
import { IconCopy } from "@sentry/icons/copy";
import { IconDashboard } from "@sentry/icons/dashboard";
import { IconGraph } from "@sentry/icons/graph";
import { IconLightning } from "@sentry/icons/lightning";
import { IconList } from "@sentry/icons/list";
import { IconPlay } from "@sentry/icons/play";
import { IconRefresh } from "@sentry/icons/refresh";
import { IconSearch } from "@sentry/icons/search";
import { IconSpan } from "@sentry/icons/span";
import { IconStack } from "@sentry/icons/stack";
import { IconStats } from "@sentry/icons/stats";
import { IconSync } from "@sentry/icons/sync";
import { IconTelescope } from "@sentry/icons/telescope";
import { IconTerminal } from "@sentry/icons/terminal";
import { IconUpgrade } from "@sentry/icons/upgrade";
import AutoReplacementsBypassProjects from "SnubaAdmin/auto_replacements_bypass_projects";
import ClickhouseMigrations from "SnubaAdmin/clickhouse_migrations";
import ClickhouseQueries from "SnubaAdmin/clickhouse_queries";
import Clusters from "SnubaAdmin/clusters";
import CopyTables from "SnubaAdmin/copy_tables";
import TracingQueries from "SnubaAdmin/tracing";
import SQLShellPage, { SystemShellPage } from "SnubaAdmin/sql_shell";
import SnQLToSQL from "SnubaAdmin/snql_to_sql";
import QuerylogQueries from "SnubaAdmin/querylog";
import OutcomesAnalyzer from "SnubaAdmin/outcomes_analyzer";
import ProductionQueries from "SnubaAdmin/production_queries";
import SnubaExplain from "SnubaAdmin/snuba_explain";
import Welcome from "SnubaAdmin/welcome";
import ViewCustomJobs from "SnubaAdmin/manual_jobs";
import RpcEndpoints from "SnubaAdmin/rpc_endpoints";
import EapStats from "SnubaAdmin/eap_stats";

const NAV_ITEMS = [
  {
    id: "overview",
    icon: IconDashboard,
    display: "Overview",
    description: "",
    component: Welcome,
  },
  {
    id: "clusters",
    icon: IconStack,
    section: "ClickHouse",
    display: "ClickHouse Clusters",
    description:
      "Inspect the ClickHouse clusters, nodes and storages in this region.",
    component: Clusters,
  },
  {
    id: "system-queries",
    icon: IconList,
    section: "ClickHouse",
    display: "System Queries",
    description:
      "Run predefined queries against ClickHouse system tables.",
    component: ClickhouseQueries,
  },
  {
    id: "system-shell",
    icon: IconTerminal,
    section: "ClickHouse",
    display: "System Shell",
    description:
      "Interactive SQL shell for querying ClickHouse system tables.",
    component: SystemShellPage,
  },
  {
    id: "copy-tables",
    icon: IconCopy,
    section: "ClickHouse",
    display: "Copy Tables",
    description:
      "Copy table definitions from a source ClickHouse host to other hosts.",
    component: CopyTables,
  },
  {
    id: "clickhouse-migrations",
    icon: IconUpgrade,
    section: "ClickHouse",
    display: "ClickHouse Migrations",
    description:
      "Check migration status and run or reverse migrations by group.",
    component: ClickhouseMigrations,
  },
  {
    id: "tracing",
    icon: IconSpan,
    section: "Tracing",
    display: "ClickHouse Tracing",
    description:
      "Run a query with tracing enabled and inspect ClickHouse's trace logs.",
    component: TracingQueries,
  },
  {
    id: "tracing-shell",
    icon: IconTerminal,
    section: "Tracing",
    display: "Tracing Shell",
    description:
      "Interactive SQL shell that runs queries with ClickHouse tracing.",
    component: SQLShellPage,
  },
  {
    id: "rpc-endpoints",
    icon: IconCode,
    section: "EAP",
    display: "RPC Endpoints",
    description:
      "Send requests to EAP RPC endpoints and inspect the responses.",
    component: RpcEndpoints,
  },
  {
    id: "querylog",
    icon: IconSearch,
    section: "ClickHouse",
    display: "ClickHouse Querylog",
    description:
      "Search the Snuba querylog for what ran, who ran it and how it performed.",
    component: QuerylogQueries,
  },
  {
    id: "outcomes-analyzer",
    icon: IconGraph,
    section: "Snuba",
    display: "Outcomes Analyzer",
    description:
      "Query outcomes to see accepted, filtered and dropped events.",
    component: OutcomesAnalyzer,
  },
  {
    id: "production-queries",
    icon: IconLightning,
    section: "Snuba",
    display: "Production Queries",
    description:
      "Run SnQL queries against production data for allowed projects.",
    component: ProductionQueries,
  },
  {
    id: "run-custom-jobs",
    icon: IconPlay,
    section: "Operations",
    display: "View/Run Custom Jobs",
    description:
      "List manual jobs, check their status and run them.",
    component: ViewCustomJobs,
  },
  {
    id: "snuba-explain",
    icon: IconTelescope,
    section: "Snuba",
    display: "Snubsplain",
    description:
      "Step through how Snuba processes a query, from parsing to the final SQL.",
    component: SnubaExplain,
  },
  {
    id: "snql-to-sql",
    icon: IconSync,
    section: "Snuba",
    display: "SnQL to SQL",
    description:
      "Translate a SnQL query into the ClickHouse SQL that Snuba would run.",
    component: SnQLToSQL,
  },
  {
    id: "eap-stats",
    icon: IconStats,
    section: "EAP",
    display: "EAP Stats",
    description:
      "Sample EAP data to see item and attribute coverage.",
    component: EapStats,
  },
  {
    id: "auto-replacements-bypass-projects",
    icon: IconRefresh,
    section: "Operations",
    display: "Replacements",
    description:
      "See which projects are currently bypassing the replacements pipeline.",
    component: AutoReplacementsBypassProjects,
  },
];

// Pages without their own backend tool share their parent page's permission
const PERMISSION_OVERRIDES: Record<string, string> = {
  "tracing-shell": "tracing",
  "system-shell": "system-queries",
  "copy-tables": "system-queries",
};

function isToolAllowed(itemId: string, allowedTools: string[] | null): boolean {
  const permissionId = PERMISSION_OVERRIDES[itemId] ?? itemId;
  return (
    allowedTools?.includes(permissionId) || allowedTools?.includes("all") || false
  );
}

// The sidebar's groups, in order.
const NAV_SECTIONS = ["ClickHouse", "Tracing", "Snuba", "EAP", "Operations"];

export { NAV_ITEMS, NAV_SECTIONS, isToolAllowed };
