import React, { useState } from "react";
import { Badge } from "@sentry/scraps/badge";
import { lightTheme } from "@sentry/scraps/theme";
import { Checkbox } from "@sentry/scraps/checkbox";
import { InlineCode } from "@sentry/scraps/code";
import { CodeBlock } from "@sentry/scraps/codeBlock";
import { Disclosure } from "@sentry/scraps/disclosure";
import { Container, Flex, Grid, Stack } from "@sentry/scraps/layout";
import { Input } from "@sentry/scraps/input";
import { Heading, Text } from "@sentry/scraps/text";
import { Tooltip } from "@sentry/scraps/tooltip";
import { Table } from "SnubaAdmin/table";
import NumberField from "SnubaAdmin/utils/number_field";
import Client from "SnubaAdmin/api_client";
import ExecuteButton from "SnubaAdmin/utils/execute_button";
import {
  DimensionRow,
  EapStatsRequest,
  EapStatsResult,
  ProfileCoverage,
  QueryTypeBucket,
} from "SnubaAdmin/eap_stats/types";

function formatBytes(n: number): string {
  if (!n || n <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) {
    v /= 1024;
    i += 1;
  }
  return `${v.toFixed(v >= 10 || i === 0 ? 0 : 1)} ${units[i]}`;
}

function formatDurationMs(ms: number): string {
  if (!ms || ms <= 0) return "0 ms";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)} s`;
  return `${(ms / 60_000).toFixed(1)} min`;
}

function formatCpuUs(us: number): string {
  if (!us || us <= 0) return "0";
  if (us < 1000) return `${Math.round(us)} µs`;
  if (us < 1_000_000) return `${(us / 1000).toFixed(1)} ms`;
  return `${(us / 1_000_000).toFixed(2)} s`;
}

function formatCount(n: number): string {
  if (n == null) return "0";
  return n.toLocaleString();
}

function formatPct(n: number): string {
  if (!n) return "0%";
  if (n < 0.1) return "<0.1%";
  return `${n.toFixed(1)}%`;
}

// Prefer virtual CPU time when present; it already covers threaded work.
function cpuTotalUs(r: {
  cpu_user_us: number;
  cpu_system_us: number;
  cpu_virtual_us: number;
}): number {
  return r.cpu_virtual_us || r.cpu_user_us + r.cpu_system_us;
}

function ResourceCard({
  label,
  value,
  sub,
}: {
  label: string;
  value: string;
  sub?: string;
}) {
  return (
    <Paper>
      <Text as="div" size="sm" variant="muted" uppercase bold>
        {label}
      </Text>
      <Text as="div" size="xl" bold>
        {value}
      </Text>
      {sub ? (
        <Text as="div" size="sm" variant="muted">
          {sub}
        </Text>
      ) : null}
    </Paper>
  );
}

type Coverage = "success" | "warning" | "danger";

function coverageVariant(pct: number): Coverage {
  if (pct >= 80) return "success";
  if (pct >= 50) return "warning";
  return "danger";
}

// Sentry's graphics tokens for coverage levels and the breakdown bars.
const BAR_COLORS = {
  success: lightTheme.tokens.graphics.success.vibrant,
  warning: lightTheme.tokens.graphics.warning.vibrant,
  danger: lightTheme.tokens.graphics.danger.vibrant,
  blue: lightTheme.tokens.graphics.accent.vibrant,
  violet: lightTheme.tokens.graphics.promotion.vibrant,
};

function Paper(props: { children: React.ReactNode; style?: React.CSSProperties }) {
  return (
    <Container border="primary" radius="md" padding="xl" style={props.style}>
      {props.children}
    </Container>
  );
}

function ProgressBar({ value, color, height }: { value: number; color: string; height: number }) {
  return (
    <div
      role="progressbar"
      aria-valuenow={value}
      aria-valuemin={0}
      aria-valuemax={100}
      style={{ height, borderRadius: height, backgroundColor: lightTheme.tokens.background.tertiary, overflow: "hidden" }}
    >
      <div style={{ width: `${value}%`, height: "100%", backgroundColor: color }} />
    </div>
  );
}

// As many columns as fit, so the cards reflow on narrow screens.
const THREE_COLUMNS = "repeat(auto-fill, minmax(min(100%, 380px), 1fr))";
const FOUR_COLUMNS = "repeat(auto-fill, minmax(min(100%, 280px), 1fr))";

function ProfileCoveragePanel({ coverage }: { coverage: ProfileCoverage }) {
  if (!coverage?.enabled) {
    return (
      <Paper>
        <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Profile coverage</Heading>
        <Text as="p" variant="muted" size="md">
          ProfileEvents enrichment is off. CPU / memory / IO / network totals are unavailable.
        </Text>
      </Paper>
    );
  }

  return (
    <Paper>
      <Flex justify="between" align="center" gap="xl" marginBottom="lg">
        <div>
          <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Profile coverage</Heading>
          <Text as="p" size="md" variant="muted">
            Share of this sample backed by ClickHouse ProfileEvents. Prefer
            bytes-weighted coverage when judging whether CPU/mem/IO/network
            aggregates are representative.
          </Text>
        </div>
        {coverage.query_ids_capped ? (
          <Badge variant="warning">query_id lookup capped</Badge>
        ) : null}
      </Flex>
      <Grid columns={THREE_COLUMNS} gap="xl">
        <ResourceCard
          label="% queries profiled"
          value={formatPct(coverage.pct_queries_profiled)}
          sub={`${formatCount(coverage.queries_profiled)} / ${formatCount(
            coverage.queries_total
          )} requests`}
        />
        <ResourceCard
          label="% bytes profiled"
          value={formatPct(coverage.pct_bytes_profiled)}
          sub={`${formatBytes(coverage.bytes_profiled)} / ${formatBytes(
            coverage.bytes_total
          )}`}
        />
        <ResourceCard
          label="% duration profiled"
          value={formatPct(coverage.pct_duration_profiled)}
          sub={`${formatDurationMs(coverage.duration_ms_profiled)} / ${formatDurationMs(
            coverage.duration_ms_total
          )}`}
        />
        <ResourceCard
          label="% query_ids matched"
          value={formatPct(coverage.pct_query_ids_matched)}
          sub={`${formatCount(coverage.query_ids_matched)} / ${formatCount(
            coverage.query_ids_looked_up
          )} looked up`}
        />
        <ResourceCard
          label="Requests with query_id"
          value={formatCount(coverage.queries_with_query_id)}
          sub={`${formatPct(coverage.pct_queries_with_query_id_profiled)} of those profiled`}
        />
        <ResourceCard
          label="Unique query_ids sampled"
          value={formatCount(coverage.query_ids_sampled)}
          sub={
            coverage.query_ids_capped
              ? `lookup capped at ${formatCount(coverage.query_ids_looked_up)}`
              : "all unique ids looked up"
          }
        />
      </Grid>
      <div style={{ height: 12 }} />
      <Text as="div" size="sm" variant="muted" style={{ marginBottom: 4 }}>
        Bytes-weighted coverage
      </Text>
      <ProgressBar
        value={Math.min(100, coverage.pct_bytes_profiled || 0)}
        height={16}
        color={BAR_COLORS[coverageVariant(coverage.pct_bytes_profiled || 0)]}
      />
    </Paper>
  );
}

function TotalsPanel({
  result,
}: {
  result: EapStatsResult;
}) {
  const r = result.total_resources;
  const cpu = cpuTotalUs(r);
  const io = r.io_selected_bytes + r.io_read_compressed_bytes;
  const net = r.network_receive_bytes + r.network_send_bytes;
  const coverage = result.profile_coverage;

  return (
    <Stack gap="lg">
      <Flex gap="lg" align="center" wrap="wrap">
        <Heading as="h3" style={{ fontSize: 16, fontWeight: 600 }}>Sample summary</Heading>
        <Badge variant="info">{formatCount(result.rows_scanned)} rows</Badge>
        <Badge variant="success">{formatCount(result.rows_categorized)} categorized</Badge>
        {result.rows_failed > 0 ? (
          <Badge variant="warning">{formatCount(result.rows_failed)} uncategorized</Badge>
        ) : null}
        {coverage?.enabled ? (
          <Badge variant={coverageVariant(coverage.pct_bytes_profiled || 0)}>
            {formatPct(coverage.pct_bytes_profiled)} bytes profiled
          </Badge>
        ) : (
          <Badge variant="muted">ProfileEvents off</Badge>
        )}
      </Flex>
      <ProfileCoveragePanel coverage={coverage} />
      <Grid columns={FOUR_COLUMNS} gap="xl">
        <ResourceCard
          label="Bytes scanned"
          value={formatBytes(r.bytes_scanned)}
          sub={`avg ${formatBytes(
            result.rows_scanned ? r.bytes_scanned / result.rows_scanned : 0
          )} / query`}
        />
        <ResourceCard
          label="Duration"
          value={formatDurationMs(r.duration_ms)}
          sub={`avg ${formatDurationMs(
            result.rows_scanned ? r.duration_ms / result.rows_scanned : 0
          )} / query`}
        />
        <ResourceCard
          label="CPU (ProfileEvents)"
          value={formatCpuUs(cpu)}
          sub={`user ${formatCpuUs(r.cpu_user_us)} · sys ${formatCpuUs(
            r.cpu_system_us
          )}`}
        />
        <ResourceCard
          label="Memory peak"
          value={formatBytes(r.memory_peak_bytes)}
          sub={`usage sum ${formatBytes(r.memory_usage_bytes)}`}
        />
        <ResourceCard
          label="IO"
          value={formatBytes(io)}
          sub={`selected ${formatBytes(r.io_selected_bytes)} · compressed ${formatBytes(
            r.io_read_compressed_bytes
          )}`}
        />
        <ResourceCard
          label="Network"
          value={formatBytes(net)}
          sub={`rx ${formatBytes(r.network_receive_bytes)} · tx ${formatBytes(
            r.network_send_bytes
          )}`}
        />
        <ResourceCard
          label="Rows selected"
          value={formatCount(r.io_selected_rows)}
        />
        <ResourceCard
          label="Realtime (CH)"
          value={formatCpuUs(r.realtime_us)}
        />
      </Grid>
    </Stack>
  );
}

function PctBar({ value, color }: { value: number; color?: string }) {
  return (
    <Tooltip title={formatPct(value)} containerDisplayMode="block">
      <ProgressBar value={Math.min(100, value)} height={8} color={color || BAR_COLORS.blue} />
    </Tooltip>
  );
}

function BreakdownMap({ data }: { data: Record<string, number> }) {
  const entries = Object.entries(data || {});
  if (!entries.length) return <Text variant="muted">—</Text>;
  return (
    <Text size="md">
      {entries
        .map(([k, v]) => `${k}: ${v.toLocaleString()}`)
        .join(" · ")}
    </Text>
  );
}

function QueryTypeTable({ buckets }: { buckets: QueryTypeBucket[] }) {
  if (!buckets.length) {
    return <Text as="p" variant="muted">No categorized rows in this sample.</Text>;
  }

  return (
    <Stack gap="md">
      {buckets.map((b) => {
        const r = b.resources;
        const cpu = cpuTotalUs(r);
        const io = r.io_selected_bytes + r.io_read_compressed_bytes;
        const net = r.network_receive_bytes + r.network_send_bytes;
        return (
          <Disclosure variant="outline" key={b.query_type}>
            <Disclosure.Title className="disclosure-title-fill">
              <Flex justify="between" align="center" gap="xl" wrap="nowrap" style={{ flex: 1, paddingRight: 12 }}>
                <div style={{ minWidth: 180 }}>
                  <Text as="div" bold>{b.query_type}</Text>
                  <Text as="div" size="sm" variant="muted">
                    {formatCount(b.query_count)} queries · {formatPct(b.pct_of_queries)} of sample
                  </Text>
                </div>
                <div style={{ flex: 1, maxWidth: 220 }}>
                  <Text as="div" size="sm" variant="muted">
                    Bytes {formatPct(b.pct_of_bytes)}
                  </Text>
                  <PctBar value={b.pct_of_bytes} color={BAR_COLORS.blue} />
                </div>
                <div style={{ flex: 1, maxWidth: 220 }}>
                  <Text as="div" size="sm" variant="muted">
                    CPU {formatPct(b.pct_of_cpu)}
                  </Text>
                  <PctBar value={b.pct_of_cpu} color={BAR_COLORS.violet} />
                </div>
                <div style={{ minWidth: 180, textAlign: "right" }}>
                  <Text as="div" size="md" bold>
                    {formatBytes(r.bytes_scanned)}
                  </Text>
                  <Text as="div" size="sm" variant="muted">
                    {formatCpuUs(cpu)} CPU · {formatBytes(r.memory_peak_bytes)} peak mem
                  </Text>
                  <Text as="div" size="sm" variant="muted">
                    profiled {formatPct(b.pct_bytes_profiled)} bytes · {formatPct(b.pct_queries_profiled)} queries
                  </Text>
                </div>
              </Flex>
            </Disclosure.Title>
            <Disclosure.Content>
              <Grid columns={FOUR_COLUMNS} gap="xl">
                <ResourceCard label="Bytes scanned" value={formatBytes(r.bytes_scanned)} sub={`avg ${formatBytes(b.avg_bytes_scanned)}`} />
                <ResourceCard label="Duration" value={formatDurationMs(r.duration_ms)} sub={`avg ${formatDurationMs(b.avg_duration_ms)}`} />
                <ResourceCard label="CPU" value={formatCpuUs(cpu)} sub={`${formatPct(b.pct_of_cpu)} of total`} />
                <ResourceCard label="Memory peak" value={formatBytes(r.memory_peak_bytes)} sub={`${formatPct(b.pct_of_memory_peak)} of total`} />
                <ResourceCard label="IO" value={formatBytes(io)} sub={`${formatPct(b.pct_of_io)} of total`} />
                <ResourceCard label="Network" value={formatBytes(net)} sub={`${formatPct(b.pct_of_network)} of total`} />
                <ResourceCard label="Selected rows" value={formatCount(r.io_selected_rows)} />
                <ResourceCard label="ProfileEvents matched" value={formatCount(r.profile_events_matched)} />
              </Grid>
              <div style={{ height: 16 }} />
              <Heading as="h5" style={{ fontSize: 14, fontWeight: 600 }}>Breakdowns</Heading>
              <table style={breakdownTableStyle}>
                <tbody>
                  {[
                    ["Trace item type", b.by_trace_item_type],
                    ["Filter profile", b.by_filter_profile],
                    ["Top referrers", b.by_referrer],
                  ].map(([name, data], idx) => (
                    <tr key={idx} style={idx % 2 === 0 ? stripedRowStyle : undefined}>
                      <td style={{ ...breakdownCellStyle, width: 160 }}>
                        <Text bold>{name as string}</Text>
                      </td>
                      <td style={breakdownCellStyle}>
                        <BreakdownMap data={data as Record<string, number>} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
              {b.examples?.length ? (
                <>
                  <div style={{ height: 16 }} />
                  <Heading as="h5" style={{ fontSize: 14, fontWeight: 600 }}>Example queries</Heading>
                  <Table
                    headerData={["Time", "Referrer", "Org", "Bytes", "Duration", "CPU", "Mem peak", "Filter", "Request ID"]}
                    rowData={b.examples.map((ex) => [
                      ex.timestamp,
                      <InlineCode variant="neutral">{ex.referrer || "—"}</InlineCode>,
                      ex.organization ?? "—",
                      formatBytes(ex.bytes_scanned || 0),
                      formatDurationMs(ex.duration_ms || 0),
                      formatCpuUs(ex.cpu_us || 0),
                      formatBytes(ex.memory_peak_bytes || 0),
                      <InlineCode variant="neutral">{ex.query_info?.filter_profile || "—"}</InlineCode>,
                      <InlineCode variant="neutral">{ex.request_id}</InlineCode>,
                    ])}
                  />
                </>
              ) : null}
            </Disclosure.Content>
          </Disclosure>
        );
      })}
    </Stack>
  );
}

function DimensionTable({
  title,
  rows,
}: {
  title: string;
  rows: DimensionRow[];
}) {
  return (
    <Stack gap="md">
      <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>{title}</Heading>
      {!rows.length ? (
        <Text as="p" variant="muted">No data</Text>
      ) : (
        <Table
          headerData={[title, "Queries", "Bytes scanned", "% bytes", "CPU", "% CPU"]}
          rowData={rows.map((row) => [
            <InlineCode variant="neutral">{row.key}</InlineCode>,
            formatCount(row.query_count),
            formatBytes(row.total_bytes_scanned),
            <div style={{ minWidth: 120 }}>
              <Text as="div" size="sm">{formatPct(row.pct_of_bytes)}</Text>
              <PctBar value={row.pct_of_bytes} />
            </div>,
            formatCpuUs(row.total_cpu_us),
            <div style={{ minWidth: 120 }}>
              <Text as="div" size="sm">{formatPct(row.pct_of_cpu)}</Text>
              <PctBar value={row.pct_of_cpu} color={BAR_COLORS.violet} />
            </div>,
          ])}
        />
      )}
    </Stack>
  );
}

function EapStats(props: { api: Client }) {
  const [hours, setHours] = useState<number | "">(6);
  const [maxRows, setMaxRows] = useState<number | "">(1000);
  const [referrer, setReferrer] = useState("");
  const [referrerContains, setReferrerContains] = useState("");
  const [organizationId, setOrganizationId] = useState<number | "">("");
  const [includeProfileEvents, setIncludeProfileEvents] = useState(true);
  const [result, setResult] = useState<EapStatsResult | null>(null);
  const [error, setError] = useState<string | null>(null);

  function execute() {
    setError(null);
    const body: EapStatsRequest = {
      hours: typeof hours === "number" ? hours : 6,
      max_rows: typeof maxRows === "number" ? maxRows : 1000,
      include_profile_events: includeProfileEvents,
    };
    if (referrer.trim()) body.referrer = referrer.trim();
    if (referrerContains.trim()) body.referrer_contains = referrerContains.trim();
    if (organizationId !== "" && organizationId != null) {
      body.organization_id = organizationId;
    }
    return props.api
      .runEapStats(body)
      .then((res) => {
        setResult(res);
      })
      .catch((err) => {
        const message =
          err?.error?.message || err?.message || JSON.stringify(err) || "Request failed";
        setError(String(message));
        setResult(null);
      });
  }

  return (
    <div style={{ maxWidth: 1400 }}>
      <Text as="p" variant="muted" style={{ maxWidth: 900 }}>
        Sample recent EAP rows from the Snuba querylog, categorize each request by
        query shape, and aggregate resource cost (bytes scanned, duration, and
        ClickHouse ProfileEvents for CPU / memory / IO / network). Queries run with
        max_threads=0 so whole-dataset scans can use all ClickHouse cores. Check
        profile coverage % before trusting CPU/mem/IO/network totals.
      </Text>
      <div style={{ height: 16 }} />

      <Paper>
        <Grid columns={THREE_COLUMNS} gap="xl">
          <Field label="Lookback hours" description="Max 168 (7 days)">
            <NumberField
              min={1}
              max={168}
              value={String(hours)}
              onChange={(text) => setHours(toNumber(text))}
            />
          </Field>
          <Field label="Max rows" description="Sample size (max 500000). Uses max_threads=0.">
            <NumberField
              min={1}
              max={500000}
              step={1000}
              value={String(maxRows)}
              onChange={(text) => setMaxRows(toNumber(text))}
            />
          </Field>
          <Field label="Organization ID" description="Optional filter">
            <NumberField
              min={1}
              value={String(organizationId)}
              onChange={(text) => setOrganizationId(toNumber(text))}
            />
          </Field>
          <Field label="Referrer equals" description="Exact match">
            <Input
              value={referrer}
              onChange={(e) => setReferrer(e.currentTarget.value)}
              placeholder="api.organization_events"
            />
          </Field>
          <Field label="Referrer contains" description="Substring match">
            <Input
              value={referrerContains}
              onChange={(e) => setReferrerContains(e.currentTarget.value)}
              placeholder="eap"
            />
          </Field>
          <Flex as="label" gap="md" align="end" style={{ paddingBottom: 4 }}>
            <Checkbox
              checked={includeProfileEvents}
              onChange={(e) => setIncludeProfileEvents(e.currentTarget.checked)}
            />
            <Text size="md">
              Enrich with ClickHouse ProfileEvents (CPU / mem / IO / network)
            </Text>
          </Flex>
        </Grid>
        <div style={{ height: 16 }} />
        <ExecuteButton onClick={execute} disabled={false} />
      </Paper>

      {error ? (
        <>
          <div style={{ height: 16 }} />
          <Paper style={{ borderColor: lightTheme.tokens.border.danger.moderate }}>
            <Text as="div" variant="danger" bold>
              Error
            </Text>
            <CodeBlock>{error}</CodeBlock>
          </Paper>
        </>
      ) : null}

      {result ? (
        <>
          <div style={{ height: 20 }} />
          <TotalsPanel result={result} />
          <div style={{ height: 20 }} />
          <Heading as="h3" style={{ fontSize: 16, fontWeight: 600 }}>By query type</Heading>
          <Text as="p" size="md" variant="muted" style={{ marginBottom: 12 }}>
            Expand a row for full resource breakdown, filter/item-type mix, and
            example request ids.
          </Text>
          <QueryTypeTable buckets={result.by_query_type} />
          <div style={{ height: 20 }} />
          <Stack gap="xl">
            <DimensionTable title="Filter profile" rows={result.by_filter_profile} />
            <DimensionTable title="Trace item type" rows={result.by_trace_item_type} />
            <DimensionTable title="Referrer" rows={result.by_referrer} />
          </Stack>
        </>
      ) : null}
    </div>
  );
}

// An empty input is "", like the number inputs this replaced.
function toNumber(value: string): number | "" {
  return value === "" ? "" : Number(value);
}

// A labelled form field with a hint under the label.
function Field(props: { label: string; description: string; children: React.ReactNode }) {
  return (
    <label style={{ display: "flex", flexDirection: "column", gap: 4 }}>
      <Text size="md" bold>{props.label}</Text>
      <Text size="sm" variant="muted">{props.description}</Text>
      {props.children}
    </label>
  );
}

const breakdownTableStyle = {
  width: "100%",
  borderCollapse: "collapse" as const,
  border: `1px solid ${lightTheme.tokens.border.secondary}`,
  fontSize: 14,
};

const breakdownCellStyle = {
  padding: "7px 10px",
  borderBottom: `1px solid ${lightTheme.tokens.border.secondary}`,
};

const stripedRowStyle = {
  backgroundColor: lightTheme.tokens.background.secondary,
};

export default EapStats;
