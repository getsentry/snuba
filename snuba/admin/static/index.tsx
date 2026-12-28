import React, { useEffect, useState } from "react";
import ReactDOM from "react-dom/client";

import * as Sentry from "@sentry/react";
import Header from "SnubaAdmin/header";
import Body from "SnubaAdmin/body";
import { NAV_ITEMS } from "SnubaAdmin/data";
import Client from "SnubaAdmin/api_client";
import { ThemeProvider } from "@emotion/react";
import { darkTheme, lightTheme } from "@sentry/scraps/theme";
import { GlobalModal } from "@sentry/scraps/modal";
import { COLORS, GlobalStyles, sloganTiling } from "SnubaAdmin/theme";
import Sidebar from "SnubaAdmin/sidebar";
import { ShellStateProvider } from "SnubaAdmin/sql_shell/shell_context";

// Sentry's fonts; Scraps' theme names them but doesn't ship them.
import '@fontsource/rubik/latin-400.css';
import '@fontsource/rubik/latin-500.css';
import '@fontsource/rubik/latin-600.css';
import '@fontsource/rubik/latin-700.css';
import '@fontsource/roboto-mono/latin-400.css';
import '@fontsource/roboto-mono/latin-500.css';
import 'prismjs/plugins/line-numbers/prism-line-numbers.css';
import './styles.css';

const containerStyle = {
  display: "flex",
  flexDirection: "column" as const,
  height: "100%",
  backgroundColor: COLORS.PAGE_BG,
  color: COLORS.TEXT_DEFAULT,
};

const bodyStyle = {
  flexGrow: 1,
  display: "flex",
  minHeight: 0,
};

// Scrolls on its own, so the sidebar stays put. Positioned so absolutely
// placed content, like visually hidden labels, scrolls with it rather than
// stretching the window and adding a second scrollbar.
const mainStyle = {
  flex: 1,
  minWidth: 0,
  overflow: "auto",
  position: "relative" as const,
};

const SIDEBAR_COLLAPSED_KEY = "snuba-admin-sidebar-collapsed";
const THEME_KEY = "snuba-admin-theme";

let client = Client();
client.getSettings().then((settings) => {
  if (settings.dsn != "") {
    Sentry.init({
      dsn: settings.dsn,
      integrations: [
        Sentry.browserTracingIntegration(),
        Sentry.replayIntegration({ maskAllText: false, blockAllMedia: false }),
        Sentry.browserProfilingIntegration(),
      ],
      // Performance Monitoring
      tracesSampleRate: settings.tracesSampleRate,
      // Profiles
      profileSessionSampleRate: settings.profileSessionSampleRate,
      tracePropagationTargets: settings.tracePropagationTargets ?? undefined,
      // Session Replay
      replaysSessionSampleRate: settings.replaysSessionSampleRate,
      replaysOnErrorSampleRate: settings.replaysOnErrorSampleRate,
    });
    Sentry.setUser({ email: settings.userEmail });
  }
});

ReactDOM.createRoot(document.getElementById("root")!).render(<App />);

function App() {
  const [activeTab, setActiveTab] = useState<string | null>(null);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(() => {
    try {
      return localStorage.getItem(SIDEBAR_COLLAPSED_KEY) === "true";
    } catch {
      return false;
    }
  });

  // Follows the OS setting until the user picks a theme.
  const [themeType, setThemeType] = useState<"light" | "dark">(() => {
    try {
      const saved = localStorage.getItem(THEME_KEY);
      if (saved === "light" || saved === "dark") return saved;
    } catch {}
    return window.matchMedia?.("(prefers-color-scheme: dark)").matches
      ? "dark"
      : "light";
  });
  const theme = themeType === "dark" ? darkTheme : lightTheme;

  function toggleTheme() {
    const next = themeType === "dark" ? "light" : "dark";
    setThemeType(next);
    try {
      localStorage.setItem(THEME_KEY, next);
    } catch {}
  }

  function toggleSidebar() {
    const next = !sidebarCollapsed;
    setSidebarCollapsed(next);
    try {
      localStorage.setItem(SIDEBAR_COLLAPSED_KEY, String(next));
    } catch {}
  }

  // state.activeTab is only null on the initial page load
  // In this case, attempt to parse window.location.hash to determine
  // the active page
  if (activeTab === null) {
    let currentHash = window.location.hash;
    try {
      const tab = getTab(currentHash);
      setActiveTab(tab);
    } catch {
      navigate(NAV_ITEMS[0].id);
    }
  }

  // Pages can link to each other with plain hrefs (e.g. the overview tiles),
  // so keep the active tab in sync with the hash.
  useEffect(() => {
    function onHashChange() {
      try {
        setActiveTab(getTab(window.location.hash));
      } catch {}
    }
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  function navigate(nextTab: string) {
    setActiveTab(nextTab);
    window.location.hash = nextTab;
  }

  return (
    <ThemeProvider theme={theme}>
      <GlobalStyles />
      <ShellStateProvider>
        <div style={containerStyle}>
          <Header
            api={client}
            active={activeTab}
            sidebarCollapsed={sidebarCollapsed}
            themeType={themeType}
            onToggleTheme={toggleTheme}
          />
          <div style={bodyStyle}>
            <Sidebar
              api={client}
              active={activeTab}
              collapsed={sidebarCollapsed}
              onToggle={toggleSidebar}
            />
            <main
              style={{
                ...mainStyle,
                // The slogan tiling is only shown on the home page.
                backgroundImage:
                  activeTab === "overview"
                    ? sloganTiling(theme.tokens.background.tertiary)
                    : undefined,
              }}
            >
              {activeTab && <Body active={activeTab} api={client} />}
            </main>
          </div>
        </div>
      </ShellStateProvider>
      <GlobalModal />
    </ThemeProvider>
  );
}

function getTab(locationHash: string): string {
  if (locationHash.charAt(0) !== "#") {
    throw new Error("invalid hash");
  }

  // Pages may carry params after the id, e.g. "#system-queries?query=...".
  const hash = locationHash.split(/[/?]/)[0];

  const navItem = NAV_ITEMS.find((item) => "#" + item.id === hash);

  if (typeof navItem === "undefined") {
    throw new Error("invalid hash");
  }

  return navItem.id;
}

export default {};
