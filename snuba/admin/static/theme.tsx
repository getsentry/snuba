import React from "react";
import { css, Global } from "@emotion/react";
import { lightTheme } from "@sentry/scraps/theme";

const tokens = lightTheme.tokens;

// The admin's palette, taken from Sentry's design tokens so hand-styled parts
// of the UI match the Scraps components next to them.
const COLORS = {
  PAGE_BG: tokens.background.primary,
  HEADER_BG: tokens.background.primary,
  HEADER_TEXT: tokens.content.headings,
  PANEL_BG: tokens.background.primary,
  // Region colors are light, so their text stays dark.
  REGION_TEXT: tokens.content.headings,
  NAV_BORDER: tokens.border.primary,
  TABLE_BORDER: tokens.border.secondary,
  TABLE_BG: tokens.background.primary,
  TABLE_HEADER_BG: tokens.background.secondary,
  TABLE_HEADER_TEXT: tokens.content.secondary,
  SNUBA_BLUE: tokens.content.accent,
  TEXT_DEFAULT: tokens.content.primary,
  TEXT_LIGHTER: tokens.content.secondary,
  TEXT_INACTIVE: tokens.content.secondary,
  BG_LIGHT: tokens.background.tertiary,
  RED: tokens.content.danger,
  WHITE: tokens.background.primary,
  BG_GRAY_LIGHT: tokens.background.tertiary,
  BG_GRAY_LIGHTER: tokens.background.secondary,
  BORDER_GRAY: tokens.border.primary,
  BORDER_GRAY_LIGHT: tokens.border.secondary,
  ERROR: tokens.content.danger,
  DANGER: tokens.content.danger,
  WARNING: tokens.content.warning,
  SUCCESS: tokens.content.success,
};

// Small uppercase label for section headings, like Sentry's panel headers.
const SECTION_HEADING_STYLE = {
  fontSize: 12,
  fontWeight: 600,
  letterSpacing: "0.02em",
  textTransform: "uppercase" as const,
  color: COLORS.TEXT_LIGHTER,
  margin: "0 0 12px 0",
};

// Page-wide base styles in Sentry's type and colors; Scraps ships none.
function GlobalStyles() {
  return (
    <Global
      styles={(theme) => css`
        *,
        *::before,
        *::after {
          box-sizing: border-box;
        }
        html,
        body,
        #root {
          margin: 0;
          height: 100%;
        }
        body {
          font-family: ${theme.font.family.sans};
          font-size: ${theme.font.size.md};
          line-height: 1.4;
          color: ${theme.tokens.content.primary};
          background: ${theme.tokens.background.primary};
          -webkit-font-smoothing: antialiased;
        }
        h1,
        h2,
        h3,
        h4,
        h5,
        h6 {
          margin: 0 0 12px;
          font-weight: 600;
          line-height: 1.2;
          color: ${theme.tokens.content.headings};
        }
        h1 {
          font-size: ${theme.font.size["2xl"]};
        }
        h2 {
          font-size: ${theme.font.size.xl};
        }
        h3 {
          font-size: ${theme.font.size.lg};
        }
        h4,
        h5,
        h6 {
          font-size: ${theme.font.size.md};
        }
        * + h2,
        * + h3 {
          margin-top: 24px;
        }
        p {
          margin: 0 0 12px;
        }
        code,
        pre,
        kbd,
        samp {
          font-family: ${theme.font.family.mono};
        }
        a {
          color: ${theme.tokens.content.accent};
          text-decoration: none;
        }
        a:hover {
          text-decoration: underline;
        }
        button,
        input,
        select,
        textarea {
          font: inherit;
        }
        table {
          border-collapse: collapse;
        }
        hr {
          border: none;
          border-top: 1px solid ${theme.tokens.border.primary};
        }
        fieldset {
          border: none;
          padding: 0;
          margin: 0 0 10px 0;
        }
      `}
    />
  );
}

// Diagonal, staggered tiling of the slogan. The fill is only a few shades off
// the page background so the pattern stays visible without competing with text.
function sloganTiling(): string {
  const fill = tokens.background.tertiary;
  const text = (x: number, y: number) =>
    `<text x='${x}' y='${y}' text-anchor='middle' dominant-baseline='middle' ` +
    `transform='rotate(-30 ${x} ${y})' font-family='Rubik,sans-serif' ` +
    `font-size='22' font-weight='700' letter-spacing='2' fill='${fill}'>MEREDITH IS #1</text>`;
  const svg =
    `<svg xmlns='http://www.w3.org/2000/svg' width='360' height='220'>` +
    text(90, 55) +
    text(270, 165) +
    `</svg>`;
  return `url("data:image/svg+xml,${encodeURIComponent(svg)}")`;
}

export { COLORS, GlobalStyles, SECTION_HEADING_STYLE, sloganTiling };
