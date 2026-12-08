import React, { useEffect, useState } from "react";
import { useTheme } from "@emotion/react";
import { IconChevron } from "@sentry/icons/chevron";
import Client from "SnubaAdmin/api_client";
import { NAV_ITEMS, NAV_SECTIONS, isToolAllowed } from "SnubaAdmin/data";

/**
 * Sentry-style primary navigation: the tools you can use, grouped by area.
 * Collapsed, it shows only icons, with the names as tooltips.
 */
function Sidebar(props: {
  api: Client;
  active: string | null;
  collapsed?: boolean;
  onToggle?: () => void;
}) {
  const collapsed = !!props.collapsed;
  const theme = useTheme();
  const [allowedTools, setAllowedTools] = useState<string[] | null>(null);

  useEffect(() => {
    props.api
      .getAllowedTools()
      .then((res) => setAllowedTools(res.tools))
      .catch(() => {});
  }, []);

  const overview = NAV_ITEMS.find((item) => item.id === "overview")!;
  const sections = NAV_SECTIONS.map((section) => ({
    section,
    items: NAV_ITEMS.filter(
      (item) => item.section === section && isToolAllowed(item.id, allowedTools)
    ),
  })).filter(({ items }) => items.length > 0);

  const link = (item: (typeof NAV_ITEMS)[number]) => {
    const active = item.id === props.active;
    const Icon = item.icon;
    return (
      <a
        key={item.id}
        href={`#${item.id}`}
        className="sidebar-link"
        aria-current={active ? "page" : undefined}
        aria-label={collapsed ? item.display : undefined}
        title={collapsed ? item.display : undefined}
        style={{
          ...linkStyle,
          justifyContent: collapsed ? "center" : undefined,
          color: active
            ? theme.tokens.content.accent
            : theme.tokens.content.primary,
          backgroundColor: active
            ? theme.tokens.background.transparent.accent.muted
            : undefined,
          fontWeight: active ? 600 : 400,
        }}
      >
        <Icon size="sm" />
        {!collapsed && <span style={labelStyle}>{item.display}</span>}
      </a>
    );
  };

  return (
    <nav
      aria-label="Tools"
      style={{
        ...sidebarStyle,
        width: collapsed ? COLLAPSED_WIDTH_PX : EXPANDED_WIDTH_PX,
        backgroundColor: theme.tokens.background.secondary,
        borderRight: `1px solid ${theme.tokens.border.primary}`,
      }}
    >
      {link(overview)}
      {sections.map(({ section, items }) => (
        <div key={section} style={sectionStyle}>
          {collapsed ? (
            <hr style={collapsedDividerStyle} />
          ) : (
            <div
              style={{
                ...sectionTitleStyle,
                color: theme.tokens.content.secondary,
              }}
            >
              {section}
            </div>
          )}
          {items.map(link)}
        </div>
      ))}
      {props.onToggle && (
        <button
          type="button"
          className="sidebar-link"
          onClick={props.onToggle}
          aria-label={collapsed ? "Expand sidebar" : "Collapse sidebar"}
          title={collapsed ? "Expand sidebar" : "Collapse sidebar"}
          style={{
            ...linkStyle,
            ...toggleStyle,
            justifyContent: collapsed ? "center" : undefined,
            color: theme.tokens.content.secondary,
          }}
        >
          <IconChevron direction={collapsed ? "right" : "left"} size="sm" />
          {!collapsed && <span style={labelStyle}>Collapse</span>}
        </button>
      )}
    </nav>
  );
}

const EXPANDED_WIDTH_PX = 232;
const COLLAPSED_WIDTH_PX = 56;

const sidebarStyle = {
  flexShrink: 0,
  overflowY: "auto" as const,
  padding: "12px 8px",
  display: "flex",
  flexDirection: "column" as const,
  gap: 2,
};

const sectionStyle = {
  display: "flex",
  flexDirection: "column" as const,
  gap: 2,
  marginTop: 16,
};

const sectionTitleStyle = {
  fontSize: 11,
  fontWeight: 600,
  textTransform: "uppercase" as const,
  letterSpacing: "0.04em",
  padding: "0 10px 4px",
};

const collapsedDividerStyle = {
  width: "100%",
  margin: "0 0 4px",
};

// Pinned to the bottom of the sidebar.
const toggleStyle = {
  marginTop: "auto",
  border: "none",
  background: "none",
  cursor: "pointer",
  font: "inherit",
};

const linkStyle = {
  display: "flex",
  alignItems: "center",
  gap: 10,
  padding: "6px 10px",
  borderRadius: 6,
  fontSize: 14,
  textDecoration: "none",
};

const labelStyle = {
  minWidth: 0,
  overflow: "hidden",
  textOverflow: "ellipsis",
  whiteSpace: "nowrap" as const,
};

export default Sidebar;
