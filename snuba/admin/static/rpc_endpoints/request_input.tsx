import React from 'react';
import { Button } from '@sentry/scraps/button';
import { Checkbox } from '@sentry/scraps/checkbox';
import { Flex } from '@sentry/scraps/layout';
import { Text } from '@sentry/scraps/text';
import { TextArea } from '@sentry/scraps/textarea';
import { ExampleRequestAccordion } from 'SnubaAdmin/rpc_endpoints/example_request_accordion';
import { RequestInputProps } from 'SnubaAdmin/rpc_endpoints/types';
const DEBUG_SUPPORTED_VERSIONS = ['v1'];

export const RequestInput = ({
  selectedEndpoint,
  selectedVersion,
  exampleRequestTemplates,
  requestBody,
  setRequestBody,
  debugMode,
  setDebugMode,
  isLoading,
  handleExecute,
  classes
}: RequestInputProps) => (
  <>
    <ExampleRequestAccordion
      selectedEndpoint={selectedEndpoint}
      selectedVersion={selectedVersion}
      exampleRequestTemplates={exampleRequestTemplates}
      setRequestBody={setRequestBody}
      classes={classes}
    />
    <div style={{ height: 16 }} />
    <Text as="label" htmlFor="rpc-request-body" size="md" bold>
      Request Body (JSON)
    </Text>
    <TextArea
      id="rpc-request-body"
      placeholder="Enter request body"
      value={requestBody}
      onChange={(event) => setRequestBody(event.currentTarget.value)}
      style={{ width: '100%' }}
      autosize
      rows={5}
      maxRows={15}
    />
    <div style={{ height: 16 }} />
    <Flex as="label" gap="md" align="center" className={classes.debugCheckbox}>
      <Checkbox
        checked={debugMode}
        onChange={(event) => setDebugMode(event.currentTarget.checked)}
        disabled={!DEBUG_SUPPORTED_VERSIONS.includes(selectedVersion || '')}
      />
      <Text size="md">Enable Debug Mode</Text>
    </Flex>
    <Button
      variant="primary"
      onClick={handleExecute}
      disabled={!selectedEndpoint || !requestBody || isLoading}
      busy={isLoading}
    >
      {isLoading ? 'Executing...' : 'Execute'}
    </Button>
  </>
);
