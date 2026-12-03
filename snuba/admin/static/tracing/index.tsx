import React from "react";
import { TextArea } from "@sentry/scraps/textarea";
import { Disclosure } from "@sentry/scraps/disclosure";
import { Flex, Stack } from "@sentry/scraps/layout";
import { Heading, Text } from "@sentry/scraps/text";
import { Table } from "SnubaAdmin/table";

import Client from "SnubaAdmin/api_client";
import QueryDisplay from "SnubaAdmin/tracing/query_display";
import {
  TracingResult,
  TracingSummary,
  QuerySummary,
  ExecuteSummary,
  SelectSummary,
  IndexSummary,
  StreamSummary,
  AggregationSummary,
  SortingSummary,
  ProfileEventsResults,
} from "SnubaAdmin/tracing/types";

const collapsibleStyle = {
  listStyleType: "none",
  fontFamily: "Monaco",
  width: "fit-content",
};

function TracingQueries(props: { api: Client }) {
  function tablePopulator(queryResult: TracingResult, showFormatted: boolean) {
    var elements = {};
    if (queryResult.error) {
      elements = { Error: [queryResult.error, 200] };
    } else {
      elements = { Trace: [queryResult, 400] };
    }
    return tracingOutput(elements, showFormatted);
  }

  function tracingOutput(elements: Object, showFormatted: boolean) {
    return (
      <>
        <br />
        <br />
        {Object.entries(elements).map(([title, [value, height]]) => {
          if (title === "Error") {
            return (
              <div key={value}>
                {title}
                <TextArea
                  spellCheck={false}
                  monospace
                  value={value}
                  style={{ width: "100%", height: height }}
                  readOnly
                />
              </div>
            );
          } else if (title === "Trace") {
            if (showFormatted) {
              return (
                <div>
                  <br />
                  <b>Number of rows in result set:</b> {value.num_rows_result}
                  <br />
                  {summarizedTraceDisplay(
                    value.summarized_trace_output,
                    value.profile_events_results
                  )}
                </div>
              );
            } else {
              return (
                <div>
                  <br />
                  <b>Number of rows in result set:</b> {value.num_rows_result}
                  <br />
                  {rawTraceDisplay(
                    title,
                    value.trace_output,
                    value.profile_events_results
                  )}
                </div>
              );
            }
          }
        })}
      </>
    );
  }

  function rawTraceDisplay(
    title: string,
    value?: string,
    profileEventResults?: ProfileEventsResults
  ): React.JSX.Element | undefined {
    const parsedLines: Array<string> = (value || "").split(/\n/);

    const profileEventRows: Array<string> = [];
    for (const [k, v] of Object.entries(profileEventResults || {})) {
      if (v.rows && v.rows.length > 0) {
        profileEventRows.push(k + "=>" + v.rows[0]);
      }
    }

    return (
      <ol style={collapsibleStyle} key={title + "-root"}>
        {profileEventRows.length > 0 && (
          <>
            <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Profile Events Output</Heading>
            {profileEventRows.map((line, index) => {
              const node_name = line.split("=>")[0];
              const row = line.split("=>")[1];
              return (
                <li key={title + index}>
                  <Text>
                    [ {node_name} ] {row}
                  </Text>
                </li>
              );
            })}
            <br />
          </>
        )}
        <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Trace Output</Heading>
        {parsedLines.map((line, index) => {
          return (
            <li key={title + index}>
              <Text>{line}</Text>
            </li>
          );
        })}
      </ol>
    );
  }

  function indexSummary(value: IndexSummary): React.JSX.Element {
    return (
      <Flex gap="xl" align="center" wrap="wrap">
        <Text bold>{value.table_name}: </Text>
        <Text>
          Index `{value.index_name}` has dropped {value.dropped_granules}/
          {value.total_granules} granules.
        </Text>
      </Flex>
    );
  }

  function selectSummary(value: SelectSummary): React.JSX.Element {
    return (
      <Stack gap="xl">
        <Flex gap="xl" align="center" wrap="wrap">
          <Text bold>{value.table_name}:</Text>
          <Text>
            Selected {value.parts_selected_by_partition_key}/{value.total_parts}{" "}
            parts by partition key
          </Text>
        </Flex>
        <Flex gap="xl" align="center" wrap="wrap">
          <Text bold>{value.table_name}:</Text>
          <Text>
            Primary Key selected {value.parts_selected_by_primary_key} parts,{" "}
            {value.marks_selected_by_primary_key}/{value.total_marks} marks,{" "}
            {value.marks_to_read_from_ranges} total marks to process
          </Text>
        </Flex>
      </Stack>
    );
  }

  function streamSummary(value: StreamSummary): React.JSX.Element {
    return (
      <Flex gap="xl" align="center" wrap="wrap">
        <Text bold>{value.table_name}:</Text>
        <Text>Processing granules using {value.streams} threads</Text>
      </Flex>
    );
  }

  function aggregationSummary(value: AggregationSummary): React.JSX.Element {
    return (
      <Text>
        Aggregated {value.before_row_count} to {value.after_row_count} rows
        (from {value.memory_size}) in {value.seconds} sec.
      </Text>
    );
  }

  function sortingSummary(value: SortingSummary): React.JSX.Element {
    return (
      <Text>
        Merge sorted {value.sorted_blocks} blocks, {value.rows} rows in{" "}
        {value.seconds} sec.
      </Text>
    );
  }

  function executeSummary(value: ExecuteSummary): React.JSX.Element {
    return (
      <Text>
        Read {value.rows_read} rows, {value.memory_size} in {value.seconds}{" "}
        sec., {value.rows_per_second} rows/sec., {value.bytes_per_second}/sec.
      </Text>
    );
  }

  function querySummary(value: QuerySummary): React.JSX.Element {
    const execute = value.execute_summaries?.[0] || null;
    const dist = value.is_distributed ? " (Distributed)" : "";
    const index_summaries = value.index_summaries
      ? value.index_summaries.map((s) => indexSummary(s))
      : null;
    const select_summaries = value.select_summaries
      ? value.select_summaries.map((s) => selectSummary(s))
      : null;
    const stream_summaries = value.stream_summaries
      ? value.stream_summaries.map((s) => streamSummary(s))
      : null;
    const show_filtering =
      index_summaries || select_summaries || stream_summaries;
    const aggregation_summaries = value.aggregation_summaries
      ? value.aggregation_summaries.map((s) => aggregationSummary(s))
      : null;
    const sorting_summaries = value.sorting_summaries
      ? value.sorting_summaries.map((s) => sortingSummary(s))
      : null;
    const show_aggregating = aggregation_summaries || sorting_summaries;
    return (
      <Disclosure key={value.node_name}>
        <Disclosure.Title>
          <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>
            {value.node_name} {dist}: {execute ? execute.seconds : "N/A"} sec.
          </Heading>
        </Disclosure.Title>
        <Disclosure.Content>
          <Stack gap="xl">
            {show_filtering ? <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Filtering</Heading> : null}
            {index_summaries}
            {select_summaries}
            {stream_summaries}
            {show_aggregating ? <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Aggregating</Heading> : null}
            {aggregation_summaries}
            {sorting_summaries}
            <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Total</Heading>
            {value.execute_summaries?.map((e) => executeSummary(e))}
          </Stack>
        </Disclosure.Content>
      </Disclosure>
    );
  }

  function summarizedTraceDisplay(
    value?: TracingSummary,
    profileEventResults?: ProfileEventsResults
  ): React.JSX.Element | undefined {
    if (!value || !value.query_summaries) {
      return <Text as="p">No trace data available</Text>;
    }

    let dist_node: QuerySummary | undefined;
    const nodes: QuerySummary[] = [];
    for (const [, summary] of Object.entries(value.query_summaries)) {
      if (!summary) {
        continue;
      }
      if (summary.is_distributed) {
        dist_node = summary;
      } else {
        nodes.push(summary);
      }
    }

    const profileEvents = profileEventResults || {};
    const hasProfileEvents = Object.keys(profileEvents).length > 0;

    return (
      <Stack gap="xl">
        {dist_node && querySummary(dist_node)}
        {nodes.length > 0 && (
          <Stack>{nodes.map((q: QuerySummary) => querySummary(q))}</Stack>
        )}
        {!dist_node && nodes.length === 0 && (
          <Text>No query summaries available</Text>
        )}
        {hasProfileEvents && (
          <Disclosure>
            <Disclosure.Title>
              <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Profile Events Output</Heading>
            </Disclosure.Title>
            <Disclosure.Content>
              {Object.entries(profileEvents).map(([host, event]) => (
                <Disclosure key={host}>
                  <Disclosure.Title>
                    <Heading as="h5" style={{ fontSize: 14, fontWeight: 600 }}>{host}</Heading>
                  </Disclosure.Title>
                  <Disclosure.Content>
                    <Table
                      headerData={["Event", "Number of Events"]}
                      rowData={
                        event.rows && event.rows.length > 0
                          ? Object.entries(
                              JSON.parse(event.rows[0]) as Record<string, number>
                            ).map(([key, eventValue]) => [key, eventValue])
                          : []
                      }
                    />
                  </Disclosure.Content>
                </Disclosure>
              ))}
            </Disclosure.Content>
          </Disclosure>
        )}
      </Stack>
    );
  }

  return (
    <div>
      {QueryDisplay({
        api: props.api,
        resultDataPopulator: tablePopulator,
        predefinedQueryOptions: [],
      })}
    </div>
  );
}

export default TracingQueries;
