import React, { useState } from 'react';
import { Button } from '@sentry/scraps/button';
import { CodeBlock } from '@sentry/scraps/codeBlock';
import { Disclosure } from '@sentry/scraps/disclosure';
import { Container } from '@sentry/scraps/layout';
import { ExampleRequestAccordionProps } from 'SnubaAdmin/rpc_endpoints/types';
// Loaded up front: the bundle can't lazy-load Prism grammars from a package.
import 'prismjs/components/prism-json';

export const ExampleRequestAccordion = ({
  selectedEndpoint,
  selectedVersion,
  exampleRequestTemplates,
  setRequestBody,
}: ExampleRequestAccordionProps) => {
  const [isOpened, setIsOpened] = useState(false);

  const getRequestTemplate = () =>
    selectedEndpoint && selectedVersion
      ? exampleRequestTemplates[selectedEndpoint]?.[selectedVersion] || exampleRequestTemplates.default
      : exampleRequestTemplates.default;

  return (
    // One bordered box around the title and the example, open or closed.
    <Container border="primary" radius="lg" padding="sm">
    <Disclosure expanded={isOpened} onExpandedChange={setIsOpened}>
      <Disclosure.Title>Example Request Payload</Disclosure.Title>
      {/* Scraps keeps the closed content's padding, so leave it out. */}
      {isOpened && (
      <Disclosure.Content>
        <CodeBlock language="json">
          {JSON.stringify(getRequestTemplate(), null, 2)}
        </CodeBlock>
        <Button
          onClick={() => {
            setRequestBody(JSON.stringify(getRequestTemplate(), null, 2));
            setIsOpened(false);
          }}
          style={{ marginTop: '1rem' }}
        >
          Copy to Request Body
        </Button>
      </Disclosure.Content>
      )}
    </Disclosure>
    </Container>
  );
};
