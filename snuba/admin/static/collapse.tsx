import React, { useState } from "react";
import { IconChevron } from "@sentry/icons/chevron";
import { COLORS } from "SnubaAdmin/theme";

function Collapse(props: { text: string; children: React.ReactNode }) {
  const [open, setOpen] = useState(false);
  const { text, children } = props;
  return (
    <div>
      <button
        type="button"
        aria-expanded={open}
        onClick={() => setOpen((prev) => !prev)}
        style={headerStyle}
      >
        <IconChevron direction={open ? "down" : "right"} size="xs" />
        <span>{text}</span>
      </button>
      {open && <div style={indent}>{children}</div>}
    </div>
  );
}

const headerStyle = {
  display: "flex",
  alignItems: "center",
  gap: 8,
  padding: "2px 0",
  border: "none",
  background: "none",
  font: "inherit",
  fontSize: 14,
  color: COLORS.TEXT_DEFAULT,
  cursor: "pointer",
  textAlign: "left" as const,
};

const indent = {
  marginLeft: 20,
};

export { Collapse };
