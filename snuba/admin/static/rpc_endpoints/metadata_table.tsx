import React from 'react';
import { CodeBlock } from '@sentry/scraps/codeBlock';
import { Table } from 'SnubaAdmin/table';
import { MetadataTableProps } from 'SnubaAdmin/rpc_endpoints/types';

export const MetadataTable = ({ queryInfo }: MetadataTableProps) => (
  <Table
    headerData={['Attribute', 'Value']}
    columnWidths={[1, 4]}
    rowData={Object.entries({ ...queryInfo.stats, ...queryInfo.metadata }).map(([key, value]) => [
      <strong>{key}</strong>,
      typeof value === 'object' ? (
        <CodeBlock language="json">{JSON.stringify(value, null, 2)}</CodeBlock>
      ) : (
        String(value)
      ),
    ])}
  />
);
