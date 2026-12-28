import React, { ReactNode } from "react";

import { CodeBlock } from "@sentry/scraps/codeBlock";
// Loaded up front: the bundle can't lazy-load Prism grammars from a package.
import "prismjs/components/prism-sql";
import { ExplainStep, QueryTransformData } from "SnubaAdmin/snuba_explain/types";
import { nonCollapsibleStyle } from "SnubaAdmin/snuba_explain/styles";

import { Collapse } from "../collapse";

type StepProps = {
  step: ExplainStep;
};

function QueryTransformStep(props: StepProps) {
  const { step } = props;
  const data = step.data as QueryTransformData;
  if (data.original == data.transformed) {
    return (
      <div style={nonCollapsibleStyle}>
        <span>{step.name} (no change)</span>
      </div>
    );
  }
  const code_diff = <CodeBlock language="sql">{data.diff.join("\n")}</CodeBlock>;

  return (
    <Collapse key={step.name} text={step.name}>
      {code_diff}
    </Collapse>
  );
}

function Step(props: StepProps) {
  const { step } = props;
  if (step.type === "query_transform") {
    return <QueryTransformStep step={step} />;
  } else {
    return <div />;
  }
}

export { Step };
