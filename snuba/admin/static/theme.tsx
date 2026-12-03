import React from "react";
import { css, Global } from "@emotion/react";
import { lightTheme } from "@sentry/scraps/theme";

type Tokens = typeof lightTheme.tokens;

// The admin's palette, taken from Sentry's design tokens so hand-styled parts
// of the UI match the Scraps components next to them. Each is a CSS variable
// that GlobalStyles sets from the current theme, so inline styles follow the
// light/dark switch without re-rendering.
const PALETTE = {
  PAGE_BG: (t: Tokens) => t.background.primary,
  HEADER_BG: (t: Tokens) => t.background.primary,
  HEADER_TEXT: (t: Tokens) => t.content.headings,
  PANEL_BG: (t: Tokens) => t.background.primary,
  NAV_BORDER: (t: Tokens) => t.border.primary,
  TABLE_BORDER: (t: Tokens) => t.border.secondary,
  TABLE_BG: (t: Tokens) => t.background.primary,
  TABLE_HEADER_BG: (t: Tokens) => t.background.secondary,
  TABLE_HEADER_TEXT: (t: Tokens) => t.content.secondary,
  SNUBA_BLUE: (t: Tokens) => t.content.accent,
  TEXT_DEFAULT: (t: Tokens) => t.content.primary,
  TEXT_LIGHTER: (t: Tokens) => t.content.secondary,
  TEXT_INACTIVE: (t: Tokens) => t.content.secondary,
  BG_LIGHT: (t: Tokens) => t.background.tertiary,
  RED: (t: Tokens) => t.content.danger,
  WHITE: (t: Tokens) => t.background.primary,
  BG_GRAY_LIGHT: (t: Tokens) => t.background.tertiary,
  BG_GRAY_LIGHTER: (t: Tokens) => t.background.secondary,
  BORDER_GRAY: (t: Tokens) => t.border.primary,
  BORDER_GRAY_LIGHT: (t: Tokens) => t.border.secondary,
  ERROR: (t: Tokens) => t.content.danger,
  DANGER: (t: Tokens) => t.content.danger,
  WARNING: (t: Tokens) => t.content.warning,
  SUCCESS: (t: Tokens) => t.content.success,
  HOVER_BG: (t: Tokens) => t.interactive.transparent.neutral.background.hover,
  ACCENT_BORDER: (t: Tokens) => t.border.accent.moderate,
  CHART_SUCCESS: (t: Tokens) => t.graphics.success.vibrant,
  CHART_WARNING: (t: Tokens) => t.graphics.warning.vibrant,
  CHART_DANGER: (t: Tokens) => t.graphics.danger.vibrant,
  CHART_ACCENT: (t: Tokens) => t.graphics.accent.vibrant,
  CHART_PROMOTION: (t: Tokens) => t.graphics.promotion.vibrant,
};

type PaletteName = keyof typeof PALETTE;

const cssVar = (name: string) => `--snuba-${name.toLowerCase().replace(/_/g, "-")}`;

const COLORS = {
  ...(Object.fromEntries(
    Object.keys(PALETTE).map((name) => [name, `var(${cssVar(name)})`])
  ) as Record<PaletteName, string>),
  // Region colors are light in both themes, so their text stays dark.
  REGION_TEXT: lightTheme.tokens.content.headings,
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
        :root {
          color-scheme: ${theme.type};
          ${Object.entries(PALETTE)
            .map(([name, get]) => `${cssVar(name)}: ${get(theme.tokens)};`)
            .join("\n")}
        }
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
// An SVG image can't see the page's CSS variables, so the fill is passed in.
function sloganTiling(fill: string): string {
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
