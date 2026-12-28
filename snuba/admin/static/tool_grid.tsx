import React from "react";
import { useTheme } from "@emotion/react";
import { NAV_ITEMS, isToolAllowed } from "SnubaAdmin/data";

type ToolGridProps = {
  allowedTools: string[] | null;
};

/** The overview's tool cards, styled like Sentry's. */
function ToolGrid(props: ToolGridProps) {
  const theme = useTheme();
  const tools = NAV_ITEMS.filter(
    (item) => item.id !== "overview" && isToolAllowed(item.id, props.allowedTools)
  );

  return (
    <div style={gridStyle}>
      {tools.map((item) => {
        const Icon = item.icon;
        return (
          <a key={item.id} href={`#${item.id}`} className="tool-tile" style={tileStyle}>
            <span
              style={{
                ...iconStyle,
                color: theme.tokens.content.accent,
                backgroundColor: theme.tokens.background.transparent.accent.muted,
              }}
            >
              <Icon size="md" />
            </span>
            <span style={{ ...titleStyle, color: theme.tokens.content.headings }}>
              {item.display}
            </span>
            <span style={{ ...descriptionStyle, color: theme.tokens.content.secondary }}>
              {item.description}
            </span>
          </a>
        );
      })}
    </div>
  );
}

const gridStyle = {
  display: "grid",
  gridTemplateColumns: "repeat(auto-fill, minmax(260px, 1fr))",
  gap: 16,
};

const tileStyle = {
  display: "flex",
  flexDirection: "column" as const,
  gap: 8,
  padding: 20,
  borderRadius: 8,
  textDecoration: "none",
};

const iconStyle = {
  display: "inline-flex",
  alignItems: "center",
  justifyContent: "center",
  width: 36,
  height: 36,
  borderRadius: 8,
  marginBottom: 4,
};

const titleStyle = {
  fontSize: 15,
  fontWeight: 600,
};

const descriptionStyle = {
  fontSize: 13,
  lineHeight: 1.45,
};

export default ToolGrid;
