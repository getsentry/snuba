import React from 'react';
import { CodeBlock } from '@sentry/scraps/codeBlock';
import { Disclosure } from '@sentry/scraps/disclosure';
import { Flex } from '@sentry/scraps/layout';
import { Switch } from '@sentry/scraps/switch';
import { Text } from '@sentry/scraps/text';
// Loaded up front: the bundle can't lazy-load Prism grammars from a package.
import 'prismjs/components/prism-json';
import { TraceLog } from 'SnubaAdmin/rpc_endpoints/trace_formatter';
import SummarizedTraceDisplay from 'SnubaAdmin/rpc_endpoints/summarized_trace';
import { ProfileEventsTable } from 'SnubaAdmin/rpc_endpoints/profile_events_table';
import { MetadataTable } from 'SnubaAdmin/rpc_endpoints/metadata_table';
import { QueryInfo, TracingSummary, HostProfileEvents } from 'SnubaAdmin/rpc_endpoints/types';
import { useStyles } from 'SnubaAdmin/rpc_endpoints/styles';
import { ResponseDisplayProps } from 'SnubaAdmin/rpc_endpoints/types';

const ToggleOption = ({ active, children }: { active: boolean; children: React.ReactNode }) => {
  const { classes } = useStyles();

  return (
    <Text
      className={classes.toggleOption}
      data-active={active}
      size="md"
    >
      {children}
    </Text>
  );
};

export const ResponseDisplay = ({
  response,
  showTraceLogs,
  setShowTraceLogs,
  showSummarizedView,
  setShowSummarizedView,
  summarizedTraceOutput,
  showProfileEvents,
  setShowProfileEvents,
  profileEvents,
  classes
}: ResponseDisplayProps) => (
  <>
    <div style={{ height: 16 }} />
    <h3>Response:</h3>
    <h4>Response Metadata:</h4>
    <Flex gap="2xl" align="center">
      <ToggleOption active={!showTraceLogs}>Query Metadata</ToggleOption>
      <Switch
        className={classes.viewToggle}
        checked={showTraceLogs}
        onChange={(event) => setShowTraceLogs(event.currentTarget.checked)}
      />
      <ToggleOption active={showTraceLogs}>Trace Logs</ToggleOption>
    </Flex>
    <Disclosure variant="outline">
      <Disclosure.Title>
        <Text bold>
          {showTraceLogs ? "Trace Information" : "Query Information"}
        </Text>
      </Disclosure.Title>
      <Disclosure.Content>
          {response.meta?.queryInfo ? (
            response.meta.queryInfo.map((queryInfo: QueryInfo, index: number) => (
              <div key={index}>
                {showTraceLogs ? (
                  <>
                    <h4>Trace Logs</h4>
                    <Flex gap="2xl" align="center">
                      <ToggleOption active={!showSummarizedView}>Raw Logs</ToggleOption>
                      <Switch
                        className={classes.viewToggle}
                        checked={showSummarizedView}
                        onChange={(event) => setShowSummarizedView(event.currentTarget.checked)}
                      />
                      <ToggleOption active={showSummarizedView}>Summarized</ToggleOption>
                    </Flex>
                    {queryInfo.traceLogs ? (
                      showSummarizedView ? (
                        summarizedTraceOutput ? (
                          <SummarizedTraceDisplay value={summarizedTraceOutput} classes={classes} />
                        ) : (
                          <Text>Retrieving summarized trace data...</Text>
                        )
                      ) : (
                        <TraceLog log={queryInfo.traceLogs} />
                      )
                    ) : (
                      <Text>No trace logs available</Text>
                    )}
                  </>
                ) : (
                  <>
                    <Flex gap="2xl" align="center">
                      <ToggleOption active={!showProfileEvents}>Query Stats</ToggleOption>
                      <Switch
                        className={classes.viewToggle}
                        checked={showProfileEvents}
                        onChange={(event) => setShowProfileEvents(event.currentTarget.checked)}
                      />
                      <ToggleOption active={showProfileEvents}>ClickHouse Profile Events</ToggleOption>
                    </Flex>
                    {showProfileEvents ? (
                      profileEvents ? (
                        <ProfileEventsTable profileEvents={profileEvents} classes={classes} />
                      ) : (
                        <Text>Either retrieving or no profile events available</Text>
                      )
                    ) : (
                      <MetadataTable queryInfo={queryInfo} classes={classes} />
                    )}
                  </>
                )}
              </div>
            ))
          ) : (
            <Text>No query info available</Text>
          )}
      </Disclosure.Content>
    </Disclosure>
    <div style={{ height: 16 }} />
    <h4>Response Data:</h4>
    <div className={classes.scrollableDataContainer}>
      <CodeBlock language="json">
        {JSON.stringify(
          (({ meta, ...rest }) => rest)(response),
          null,
          2
        )}
      </CodeBlock>
    </div>
  </>
);
