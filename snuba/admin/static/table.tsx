import React, { ReactNode, CSSProperties } from "react";

import { lightTheme } from "@sentry/scraps/theme";
import { COLORS } from "SnubaAdmin/theme";

type CustomTableStyles = {
  tableStyle?: CSSProperties;
  headerStyle?: CSSProperties;
  thStyle?: CSSProperties;
  tdStyle?: CSSProperties;
};

const EMPTY_CUSTOM_STYLES = {
  tableStyle: {},
  headerStyle: {},
  thStyle: {},
  tdStyle: {},
};

function createCustomTableStyles(
  styles: Partial<CustomTableStyles> = EMPTY_CUSTOM_STYLES
): CustomTableStyles {
  return { ...EMPTY_CUSTOM_STYLES, ...styles };
}

type TableProps = {
  headerData: ReactNode[];
  rowData: ReactNode[][];
  columnWidths?: number[];
  customStyles?: CustomTableStyles;
};

function Table(props: TableProps) {
  const { headerData, rowData, columnWidths } = props;

  const sumColumnWidths = columnWidths?.reduce((acc, i) => acc + i, 0) ?? 0;
  const customStyles = props.customStyles
    ? props.customStyles
    : EMPTY_CUSTOM_STYLES;
  const thisTableStyle = {
    ...tableStyle,
    ...customStyles.tableStyle,
  };
  const thisHeaderStyle = {
    ...headerStyle,
    ...customStyles.headerStyle,
  };
  const thisThStyle = {
    ...thStyle,
    ...customStyles.thStyle,
  };
  const thisTdStyle = {
    ...tdStyle,
    ...customStyles.tdStyle,
  };

  return (
    <table style={thisTableStyle}>
      <thead style={thisHeaderStyle}>
        <tr>
          {headerData.map((col, idx) => (
            <th
              key={idx}
              style={{
                ...thisThStyle,
                // Without set widths, columns size to their content.
                width: columnWidths
                  ? `${(columnWidths[idx] * 100) / sumColumnWidths}%`
                  : undefined,
              }}
            >
              {col}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rowData.length === 0 && (
          <tr>
            <td colSpan={headerData.length} style={emptyStyle}>
              No results
            </td>
          </tr>
        )}
        {rowData.map((row, rowIdx) => (
          <tr key={rowIdx}>
            {row.map((col, colIdx) => (
              <td key={colIdx} style={thisTdStyle}>
                {col}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

// Laid out like Sentry's panel tables: a rounded outline, a quiet header row
// and dividers between rows only.
const tableStyle = {
  borderCollapse: "separate" as const,
  borderSpacing: 0,
  width: "100%",
  backgroundColor: COLORS.TABLE_BG,
  border: `1px solid ${COLORS.BORDER_GRAY}`,
  borderRadius: 8,
  // Clips to the rounded corners. "hidden" would make the table a scroll
  // box of its own, which breaks the sticky header.
  overflow: "clip",
  fontSize: 14,
  marginBottom: 20,
};

const headerStyle = {
  backgroundColor: COLORS.TABLE_HEADER_BG,
  color: COLORS.TABLE_HEADER_TEXT,
};

const thStyle = {
  fontSize: 12,
  fontWeight: 600,
  textTransform: "uppercase" as const,
  letterSpacing: "0.02em",
  padding: "10px 16px",
  textAlign: "left" as const,
};

const tdStyle = {
  padding: "10px 16px",
  position: "relative" as const,
  // Breaks long values only where they don't fit.
  overflowWrap: "anywhere" as const,
  fontFamily: lightTheme.font.family.mono,
  fontSize: 13,
  borderTop: `1px solid ${COLORS.TABLE_BORDER}`,
};

// An empty table says so, like Sentry's empty panels.
const emptyStyle = {
  padding: "24px 16px",
  textAlign: "center" as const,
  color: COLORS.TEXT_LIGHTER,
  borderTop: `1px solid ${COLORS.TABLE_BORDER}`,
};

function EditableTableCell(props: {
  value: string | number;
  onChange: (value: string) => void;
}) {
  const { value, onChange } = props;

  return (
    <textarea
      value={value}
      onChange={(evt) => onChange(evt.target.value)}
      spellCheck={false}
      style={textAreaStyle}
    />
  );
}

const textAreaStyle = {
  position: "absolute" as const,
  padding: 10,
  left: 0,
  right: 0,
  top: 0,
  bottom: 0,
  width: "calc(100% - 24px)",
};

export { Table, EditableTableCell, createCustomTableStyles };
