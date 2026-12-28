import React, { useEffect, useState } from "react";
import Client from "SnubaAdmin/api_client";
import { IconDelete } from "@sentry/icons/delete";
import { Button } from "@sentry/scraps/button";
import { Flex } from "@sentry/scraps/layout";
import { Heading, Text } from "@sentry/scraps/text";
import { COLORS, SECTION_HEADING_STYLE } from "SnubaAdmin/theme";
import ToolGrid from "SnubaAdmin/tool_grid";
import { AdminRegion } from "SnubaAdmin/types";
import { regionColor } from "SnubaAdmin/utils/region_color";

function Welcome(props: { api: Client }) {
  const [adminRegions, setAdminRegions] = useState<AdminRegion[]>([]);
  const [allowedTools, setAllowedTools] = useState<string[] | null>(null);
  const [toolsError, setToolsError] = useState<string | null>(null);

  useEffect(() => {
    props.api.getAdminRegions().then((res) => {
      setAdminRegions(res);
    });
    props.api
      .getAllowedTools()
      .then((res) => {
        if (!Array.isArray(res?.tools)) {
          throw new Error("unexpected response from /tools");
        }
        setAllowedTools(res.tools);
      })
      .catch((err) => {
        setToolsError(err?.message ?? String(err));
      });
  }, []);

  async function clearSiteData() {
    if (!window.confirm("Clear all site data for Snuba Admin?")) return;
    localStorage.clear();
    sessionStorage.clear();
    document.cookie.split(";").forEach((cookie) => {
      const name = cookie.split("=")[0].trim();
      document.cookie = `${name}=; expires=Thu, 01 Jan 1970 00:00:00 GMT; path=/`;
    });
    const [cacheNames, databases] = await Promise.all([
      caches.keys(),
      indexedDB.databases(),
    ]);
    await Promise.all(cacheNames.map((name) => caches.delete(name)));
    await Promise.all(
      databases.map(
        (db) =>
          new Promise((resolve) => {
            if (!db.name) return resolve(null);
            const request = indexedDB.deleteDatabase(db.name);
            request.onsuccess = request.onerror = request.onblocked = resolve;
          })
      )
    );
    window.location.reload();
  }

  return (
    <div>
      <Flex justify="between" align="start" gap="xl" style={{ marginBottom: 24 }}>
        <div>
          <Heading as="h1" size="2xl">
            Snuba Admin
          </Heading>
          <Text as="p" variant="muted" size="md" style={{ marginTop: 6 }}>
            Tools for inspecting and operating Snuba and its ClickHouse clusters.
          </Text>
        </div>
        <Button size="sm" icon={<IconDelete />} onClick={clearSiteData}>
          Clear site data
        </Button>
      </Flex>
      {adminRegions.length > 0 && (
        <section style={sectionStyle}>
          <h2 style={headingStyle}>Regions</h2>
          <div style={regionRowStyle}>
            {adminRegions.map((region) => (
              <a
                key={region.name}
                href={region.url}
                target="_blank"
                className="region-button"
                style={{
                  ...regionButtonStyle,
                  // Match the header banner, which calls the main region "SaaS".
                  backgroundColor: regionColor(
                    region.is_main ? "SaaS" : region.name
                  ),
                }}
              >
                {region.is_main ? `SaaS (${region.name})` : region.name}
              </a>
            ))}
          </div>
        </section>
      )}
      <section style={sectionStyle}>
        <h2 style={headingStyle}>Tools</h2>
        {toolsError && (
          <p style={errorStyle}>
            Couldn't load the tools you have access to: {toolsError}
          </p>
        )}
        <ToolGrid allowedTools={allowedTools} />
      </section>
    </div>
  );
}

const sectionStyle = {
  marginBottom: 30,
};

const headingStyle = SECTION_HEADING_STYLE;

const regionRowStyle = {
  display: "flex",
  flexWrap: "wrap" as const,
  gap: 10,
};

// Same treatment as the region badge in the header.
const regionButtonStyle = {
  color: COLORS.REGION_TEXT,
  fontSize: 13,
  fontWeight: 600,
  letterSpacing: "0.04em",
  textTransform: "uppercase" as const,
  textDecoration: "none",
  padding: "6px 12px",
  borderRadius: 6,
  whiteSpace: "nowrap" as const,
};

const errorStyle = {
  fontSize: 14,
  color: COLORS.ERROR,
};

export default Welcome;
