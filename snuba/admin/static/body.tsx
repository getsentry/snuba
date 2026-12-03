import React from "react";
import { Heading, Text } from "@sentry/scraps/text";

import { NAV_ITEMS } from "SnubaAdmin/data";
import Client from "SnubaAdmin/api_client";

type Props = {
  active: string;
  api: Client;
};

function Body(props: Props) {
  const { active, ...rest } = props;
  const activeItem = NAV_ITEMS.find((item) => item.id === active)!;

  return (
    <div style={bodyStyle}>
      {/* Every tool page opens with its title, like Sentry's page headers. */}
      {activeItem.id !== "overview" && (
        <div style={pageHeaderStyle}>
          <Heading as="h1" size="2xl">
            {activeItem.display}
          </Heading>
          {activeItem.description && (
            <Text as="p" variant="muted" size="md">
              {activeItem.description}
            </Text>
          )}
        </div>
      )}
      <activeItem.component {...rest} />
    </div>
  );
}

// A column at least the screen's height, so a page can fill the rest of it.
const bodyStyle = {
  display: "flex",
  flexDirection: "column" as const,
  minHeight: "100%",
  padding: "24px 32px",
};

const pageHeaderStyle = {
  display: "flex",
  flexDirection: "column" as const,
  gap: 6,
  marginBottom: 24,
};

export default Body;
