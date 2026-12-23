import { Component, lazy, StrictMode, Suspense, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import "./theme.css";
import { initTheme } from "./theme";

initTheme();
import { useLocation } from "./router";
import { Shell } from "./components/Shell";

import { QueryHistoryPage } from "./pages/QueryHistory";

import { CopyButton, Empty, Link, Loading } from "./components/ui";

const EventsPage = lazy(() => import("./pages/SparkEvents"));
const RecoveredPage = lazy(() => import("./pages/Recovered"));
const FailuresPage = lazy(() => import("./pages/Failures"));
const RunsPage = lazy(() => import("./pages/Runs").then((m) => ({ default: m.RunsPage })));
const AppPage = lazy(() => import("./pages/App").then((m) => ({ default: m.AppPage })));
const TablesPage = lazy(() => import("./pages/Lakehouse").then((m) => ({ default: m.TablesPage })));
const ComparePage = lazy(() => import("./pages/Compare").then((m) => ({ default: m.ComparePage })));
const DevTimeline = lazy(() => import("./pages/DevTimeline").then((m) => ({ default: m.DevTimeline })));
const QueryProfilePage = lazy(() => import("./pages/QueryProfile").then((m) => ({ default: m.QueryProfilePage })));
const ConsolePage = lazy(() => import("./pages/Console").then((m) => ({ default: m.ConsolePage })));

/** After an upgrade an open tab asks for scripts that no longer exist. Reload
 *  once to get the new version, unless that was just tried. */
function reloadForUpgrade(error: unknown): boolean {
  if (!/dynamically imported module|module script|Unable to preload|error loading/i.test(String(error))) return false;
  try {
    if (Date.now() - Number(sessionStorage.getItem("ember.reloaded") ?? 0) < 30_000) return false;
    sessionStorage.setItem("ember.reloaded", String(Date.now()));
  } catch {
    return false;
  }
  location.reload();
  return true;
}

/** One broken view must not take the navigation down with it. */
class Boundary extends Component<{ path: string; children: ReactNode }, { error: Error | null }> {
  state = { error: null as Error | null };
  static getDerivedStateFromError(error: Error) {
    return { error };
  }
  componentDidCatch(error: Error) {
    reloadForUpgrade(error);
  }
  componentDidUpdate(prev: { path: string }) {
    if (prev.path !== this.props.path && this.state.error) this.setState({ error: null });
  }
  render() {
    const { error } = this.state;
    if (!error) return this.props.children;
    return (
      <div className="page-body" role="alert">
        <Empty title="This view could not be drawn">
          <p>The rest of Ember still works. Reload to try again, or open another page.</p>
          <pre className="code whitespace-pre-wrap break-words my-3 p-3 rounded-md bg-steel-1 border border-steel-2">{error.message}</pre>
          <div className="flex gap-2">
            <button className="control" onClick={() => location.reload()}>Reload</button>
            <CopyButton text={`${location.pathname}${location.search}\n${error.stack ?? error.message}`} label="Copy details" copiedLabel="Copied details" />
          </div>
        </Empty>
      </div>
    );
  }
}

function Routes() {
  const { path, search } = useLocation();
  let page;
  if (path === "/" || path === "/index.html") page = <QueryHistoryPage search={search} />;
  else if (path === "/failures/events") page = <EventsPage key={search} search={search} />;
  else if (path === "/failures/recovered") page = <RecoveredPage key={search} search={search} />;
  else if (path === "/failures") page = <FailuresPage key={search} search={search} />;
  else if (path.startsWith("/queries/")) page = <QueryProfilePage key={path} path={path} />;
  else if (path.startsWith("/engines")) page = <RunsPage />;
  else if (path.startsWith("/history/")) page = <AppPage key={path.split("/").slice(0, 4).join("/")} path={path} />;
  else if (path.startsWith("/tables")) page = <TablesPage path={path} />;
  else if (path.startsWith("/compare")) page = <ComparePage search={search} />;
  else if (path.startsWith("/dev/timeline")) page = <DevTimeline search={search} />;
  else if (path.startsWith("/query")) page = <ConsolePage />;
  else
    page = (
      <Empty title="Page not found">
        Nothing lives at {path}. <Link to="/" className="text-cool hover:underline">Go to the query history</Link>.
      </Empty>
    );
  return <Shell path={path}><Boundary path={path}><Suspense fallback={<Loading what="workspace" />}>{page}</Suspense></Boundary></Shell>;
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Routes />
  </StrictMode>,
);
