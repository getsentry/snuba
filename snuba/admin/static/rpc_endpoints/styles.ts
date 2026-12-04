import { css } from '@emotion/css';
import type { CSSInterpolation } from '@emotion/css/create-instance';
import { COLORS } from 'SnubaAdmin/theme';

// Colors are Sentry's design tokens; the trace log keeps its dark terminal look.
const styles: Record<string, CSSInterpolation> = {
  table: {
    border: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
    '& th, & td': {
      border: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
      padding: '10px',
    },
    '& th': {
      backgroundColor: COLORS.BG_GRAY_LIGHTER,
      fontWeight: 'bold',
    },
    '& td:first-of-type': {
      width: '20%',
      fontWeight: 'bold',
    },
    '& td:last-of-type': {
      width: '80%',
    },
  },
  debugCheckbox: {
    marginBottom: '16px',
  },
  traceLogsContainer: {
    maxHeight: '500px',
    overflowY: 'auto',
    backgroundColor: '#101113',
    padding: '16px',
    borderRadius: '4px',
    fontFamily: '"JetBrains Mono", "Fira Code", "Source Code Pro", "IBM Plex Mono", "Roboto Mono", "Cascadia Code", Consolas, Monaco, "Courier New", monospace',
    whiteSpace: 'pre-wrap',
    fontSize: '16px',
    '& span': {
      display: 'inline'
    },
    '& .trace-message': {
      color: '#ffffff',
    }
  },
  viewToggle: {
    marginBottom: '12px',
  },
  scrollableDataContainer: {
    maxHeight: '500px',
    overflowY: 'auto',
    backgroundColor: COLORS.PANEL_BG,
    padding: '12px',
    borderRadius: '4px',
    border: `1px solid ${COLORS.BORDER_GRAY_LIGHT}`,
  },
  toggleOption: {
    fontSize: '14px',
    transition: 'all 0.2s ease',

    '&[data-active="true"]': {
      fontWeight: 700,
      color: COLORS.SNUBA_BLUE
    },

    '&[data-active="false"]': {
      fontWeight: 700,
      color: COLORS.TEXT_LIGHTER
    }
  }
};

// Class names are generated once; the styles don't depend on props.
const classes = Object.fromEntries(
  Object.entries(styles).map(([name, style]) => [name, css(style)])
);

export const useStyles = () => ({ classes });
