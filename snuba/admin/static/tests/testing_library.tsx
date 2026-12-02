// Jest maps "@testing-library/react" here so every render gets the Scraps theme,
// like the app root does. The relative path below bypasses that mapping.
import React from "react";
import { ThemeProvider } from "@emotion/react";
import { lightTheme } from "@sentry/scraps/theme";
import * as rtl from "../../node_modules/@testing-library/react";

export * from "../../node_modules/@testing-library/react";

function ThemeWrapper({ children }: { children: React.ReactNode }) {
  return <ThemeProvider theme={lightTheme}>{children}</ThemeProvider>;
}

export function render(
  ui: React.ReactElement,
  options?: Parameters<typeof rtl.render>[1],
) {
  return rtl.render(ui, { wrapper: ThemeWrapper, ...options });
}
