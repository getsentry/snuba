import React from 'react';
import { Select } from '@sentry/scraps/select';
import { Text } from '@sentry/scraps/text';
import { EndpointSelectorProps } from 'SnubaAdmin/rpc_endpoints/types';

export const EndpointSelector = ({
  endpoints,
  selectedEndpoint,
  selectedVersion,
  handleEndpointSelect
}: EndpointSelectorProps) => (
  <>
    <div style={{ width: '100%', marginBottom: '1rem' }}>
      <Text as="label" htmlFor="rpc-endpoint-select" size="md" bold>
        Select an endpoint
      </Text>
      <Select
        id="rpc-endpoint-select"
        placeholder="Choose an endpoint"
        options={endpoints.map(endpoint => ({
          value: `${endpoint.name}_${endpoint.version}`,
          label: `${endpoint.name} (${endpoint.version})`
        }))}
        value={selectedEndpoint + "_" + selectedVersion}
        onChange={(option) => handleEndpointSelect(option.value)}
      />
    </div>
  </>
);
