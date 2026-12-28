import React from 'react';
import { Stack } from '@sentry/scraps/layout';
import { Heading } from '@sentry/scraps/text';
import { Table } from 'SnubaAdmin/table';
import { ProfileEventsTableProps } from 'SnubaAdmin/rpc_endpoints/types';

export const ProfileEventsTable = ({ profileEvents, classes }: ProfileEventsTableProps) => (
  <div className={classes.scrollableDataContainer}>
    <Stack gap="xl">
      {profileEvents.map(({ hostName, events }) => (
        <div key={hostName}>
          <Heading as="h4" style={{ fontSize: 14, fontWeight: 600 }}>Host: {hostName}</Heading>
          <Table
            headerData={['Event Name', 'Count']}
            rowData={events.map(event => [event.name, event.count])}
          />
        </div>
      ))}
    </Stack>
  </div>
);
