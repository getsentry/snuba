import { EditorView } from "@codemirror/view";
import { HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { tags } from "@lezer/highlight";
import { COLORS } from "SnubaAdmin/theme";

export const theme = EditorView.theme({
  "&": {
    fontSize: "14px",
    backgroundColor: COLORS.PANEL_BG,
    border: `1px solid ${COLORS.BORDER_GRAY}`,
    borderRadius: "4px",
  },
  ".cm-content": {
    caretColor: COLORS.TEXT_DEFAULT,
    color: COLORS.TEXT_DEFAULT,
  },
  ".cm-gutters": {
    backgroundColor: COLORS.BG_GRAY_LIGHTER,
    color: COLORS.TEXT_LIGHTER,
    borderRight: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
  },
});

// GitHub's light and dark syntax colors; light-dark() picks by the page's
// color-scheme, which GlobalStyles sets from the theme.
export const highlighting = syntaxHighlighting(
  HighlightStyle.define([
    {
      tag: [tags.standard(tags.tagName), tags.tagName],
      color: "light-dark(#116329, #7ee787)",
      fontSize: 10,
    },
    { tag: [tags.comment, tags.bracket], color: "light-dark(#6a737d, #8b949e)" },
    { tag: [tags.className, tags.propertyName], color: "light-dark(#6f42c1, #d2a8ff)" },
    {
      tag: [tags.variableName, tags.attributeName, tags.number, tags.operator],
      color: "light-dark(#005cc5, #79c0ff)",
    },
    {
      tag: [tags.keyword, tags.typeName, tags.typeOperator, tags.typeName],
      color: "light-dark(#d73a49, #ff7b72)",
    },
    { tag: [tags.string, tags.meta, tags.regexp], color: "light-dark(#032f62, #a5d6ff)" },
    { tag: [tags.name, tags.quote], color: "light-dark(#22863a, #7ee787)" },
    { tag: [tags.heading, tags.strong], color: "light-dark(#24292e, #e6edf3)", fontWeight: "bold" },
    { tag: [tags.emphasis], color: "light-dark(#24292e, #e6edf3)", fontStyle: "italic" },
    { tag: [tags.deleted], color: "light-dark(#b31d28, #ffa198)", backgroundColor: "light-dark(#ffeef0, #490202)" },
    {
      tag: [tags.atom, tags.bool, tags.special(tags.variableName)],
      color: "light-dark(#e36209, #ffa657)",
    },
    { tag: [tags.url, tags.escape, tags.regexp, tags.link], color: "light-dark(#032f62, #a5d6ff)" },
    { tag: tags.link, textDecoration: "underline" },
    { tag: tags.strikethrough, textDecoration: "line-through" },
    { tag: tags.invalid, color: "light-dark(#cb2431, #f85149)" },
  ]),
);
