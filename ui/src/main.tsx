import { lazy, StrictMode, Suspense } from "react";
import { createRoot } from "react-dom/client";
import "./theme.css";
import { initTheme } from "./theme";

initTheme();
import { useLocation } from "./router";
import { Shell } from "./components/Shell";

import { QueryHistoryPage } from "./pages/QueryHistory";

import { Empty, Link, Loading } from "./components/ui";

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
        Nothing lives at {path}. <Link to="/" className="text-cool hover:underline">Go to runs</Link>.
      </Empty>
    );
  return <Shell path={path}><Suspense fallback={<Loading what="workspace" />}>{page}</Suspense></Shell>;
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Routes />
  </StrictMode>,
);
