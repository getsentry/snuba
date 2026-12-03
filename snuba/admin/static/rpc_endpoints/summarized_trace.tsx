import React from 'react';
import { Disclosure } from '@sentry/scraps/disclosure';
import { Flex, Stack } from '@sentry/scraps/layout';
import { Heading, Text } from '@sentry/scraps/text';
import { ExecuteSummary, QuerySummary, TracingSummary } from 'SnubaAdmin/rpc_endpoints/types';

function executeSummary(value: ExecuteSummary): React.JSX.Element {
  return (
    <Text>
      Read {value.rows_read} rows, {value.memory_size} in {value.seconds} sec.,
      {value.rows_per_second} rows/sec., {value.bytes_per_second}/sec.
    </Text>
  );
}

function querySummary(value: QuerySummary): React.JSX.Element {
  const execute = value.execute_summaries?.[0] || null;
  const dist = value.is_distributed ? " (Distributed)" : "";

  return (
    <Disclosure key={value.node_name} size="sm">
      <Disclosure.Title>
        <Heading as="h6" style={{ fontSize: 12, fontWeight: 600 }}>
          {value.node_name} {dist}: {execute ? execute.seconds : "N/A"} sec.
        </Heading>
      </Disclosure.Title>
      <Disclosure.Content>
        <Stack gap="xl">
          {value.index_summaries && (
            <>
              <Heading as="h6" style={{ fontSize: 12, fontWeight: 600 }}>Filtering</Heading>
              {value.index_summaries.map((s, idx) => (
                <Flex key={idx} gap="xl" align="center" wrap="wrap">
                  <Text bold>{s.table_name}: </Text>
                  <Text>
                    Index `{s.index_name}` has dropped {s.dropped_granules}/
                    {s.total_granules} granules.
                  </Text>
                </Flex>
              ))}
            </>
          )}
          <Heading as="h6" style={{ fontSize: 12, fontWeight: 600 }}>Total</Heading>
          {value.execute_summaries?.map((e, idx) => (
            <div key={idx}>{executeSummary(e)}</div>
          ))}
        </Stack>
      </Disclosure.Content>
    </Disclosure>
  );
}

function SummarizedTraceDisplay({ value, classes }: { value: TracingSummary, classes: Record<string, string> }): React.JSX.Element {
  let dist_node;
  let nodes = [];

  for (const [_, summary] of Object.entries(value.query_summaries)) {
    if (summary.is_distributed) {
      dist_node = summary;
    } else {
      nodes.push(summary);
    }
  }

  return (
    <Stack gap="lg">
      {dist_node && querySummary(dist_node)}
      {nodes
        .filter((q) => !q.is_distributed)
        .map((q) => querySummary(q))}
    </Stack>
  );
}

export default SummarizedTraceDisplay;
