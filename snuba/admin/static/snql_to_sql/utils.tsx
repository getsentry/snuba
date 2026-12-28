import React from "react";
import { TextArea as ScrapsTextArea } from "@sentry/scraps/textarea";

function TextArea(props: {
  value: string;
  onChange: (nextValue: string) => void;
}) {
  const { value, onChange } = props;
  return (
    <ScrapsTextArea
      spellCheck={false}
      monospace
      rows={4}
      value={value}
      onChange={(evt) => onChange(evt.target.value)}
      placeholder={"Write your query here"}
    />
  );
}

function copyText(text: string) {
  window.navigator.clipboard.writeText(text);
}

export { TextArea, copyText };
