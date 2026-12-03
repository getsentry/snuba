import React, { useEffect, useState } from "react";
import { Button } from "@sentry/scraps/button";
import { Flex } from "@sentry/scraps/layout";
import { IconCheckmark } from "@sentry/icons/checkmark";
import { IconCopy } from "@sentry/icons/copy";
import { IconFile } from "@sentry/icons/file";
import { IconJson } from "@sentry/icons/json";
import { IconLink } from "@sentry/icons/link";
import { IconMarkdown } from "@sentry/icons/markdown";
import { IconTable } from "@sentry/icons/table";

// The Clipboard API only exists on secure pages (https or localhost), so
// admin served over plain http falls back to the older copy command.
function copyText(text: string): Promise<void> {
  if (window.navigator.clipboard) {
    try {
      return Promise.resolve(window.navigator.clipboard.writeText(text));
    } catch (err) {
      return Promise.reject(err);
    }
  }
  const textarea = document.createElement("textarea");
  textarea.value = text;
  textarea.style.position = "fixed";
  textarea.style.opacity = "0";
  document.body.appendChild(textarea);
  textarea.select();
  const copied = document.execCommand("copy");
  document.body.removeChild(textarea);
  return copied ? Promise.resolve() : Promise.reject(new Error("copy failed"));
}

// An icon that copies on click and briefly turns into a check.
function CopyIcon(props: {
  label: string;
  icon: React.ReactNode;
  text: string;
}) {
  const [copied, setCopied] = useState(false);

  useEffect(() => {
    if (!copied) {
      return;
    }
    const timer = setTimeout(() => setCopied(false), 1500);
    return () => clearTimeout(timer);
  }, [copied]);

  return (
    <Button
      size="xs"
      aria-label={props.label}
      tooltipProps={{ title: copied ? "Copied" : props.label }}
      icon={copied ? <IconCheckmark size="sm" /> : props.icon}
      onClick={() =>
        copyText(props.text).then(
          () => setCopied(true),
          (err) => console.error("Copy failed: ", err)
        )
      }
    />
  );
}

function QueryResultCopier(props: {
  rawInput?: string;
  jsonInput?: string;
  csvInput?: string;
  // Tab-separated, which spreadsheets and docs paste as a table.
  tableInput?: string;
  // A Markdown table, for pasting into docs, PRs or chat.
  markdownInput?: string;
  linkInput?: string;
  // Icons with tooltips instead of labelled buttons, for tight spaces.
  compact?: boolean;
}) {
  if (props.compact) {
    return (
      <Flex gap="xs" align="center" wrap="wrap">
        {props.tableInput && (
          <CopyIcon
            label="Copy as table"
            icon={<IconCopy size="sm" />}
            text={props.tableInput}
          />
        )}
        {props.markdownInput && (
          <CopyIcon
            label="Copy as Markdown"
            icon={<IconMarkdown size="sm" />}
            text={props.markdownInput}
          />
        )}
        {props.rawInput && (
          <CopyIcon
            label="Copy Raw"
            icon={<IconFile size="sm" />}
            text={props.rawInput}
          />
        )}
        {props.jsonInput && (
          <CopyIcon
            label="Copy JSON"
            icon={<IconJson size="sm" />}
            text={props.jsonInput}
          />
        )}
        {props.csvInput && (
          <CopyIcon
            label="Copy CSV"
            icon={<IconTable size="sm" />}
            text={props.csvInput}
          />
        )}
        {props.linkInput && (
          <CopyIcon
            label="Share query"
            icon={<IconLink size="sm" />}
            text={props.linkInput}
          />
        )}
      </Flex>
    );
  }

  return <Flex gap="md" align="center" wrap="wrap">
    {props.rawInput && (
      <Button onClick={() => copyText(props.rawInput || "")}>
        Copy to clipboard (Raw)
      </Button>
    )}
    {props.jsonInput && (
      <Button onClick={() => copyText(props.jsonInput || "")}>
        Copy to clipboard (JSON)
      </Button>
    )}
    {props.csvInput && (
      <Button onClick={() => copyText(props.csvInput || "")}>
        Copy to clipboard (CSV)
      </Button>
    )}
    {props.linkInput && (
      <Button onClick={() => copyText(props.linkInput || "")}>
        Share query
      </Button>
    )}
  </Flex>;
}

export default QueryResultCopier;
