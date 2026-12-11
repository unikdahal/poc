import { lazy, StrictMode, Suspense } from "react";
import { createRoot } from "react-dom/client";
import "./theme.css";
import { initTheme } from "./theme";

initTheme();
import { useLocation } from "./router";
import { Shell } from "./components/Shell";
import { RunsPage } from "./pages/Runs";
import { AppPage } from "./pages/App";
import { PipelinesPage, TablesPage } from "./pages/Lakehouse";
import { ComparePage } from "./pages/Compare";
import { DevTimeline } from "./pages/DevTimeline";
import { QueryHistoryPage } from "./pages/QueryHistory";
import { QueryProfilePage } from "./pages/QueryProfile";
import { Empty, Link, Loading } from "./components/ui";

const ConsolePage = lazy(() => import("./pages/Console").then((m) => ({ default: m.ConsolePage })));

function Routes() {
  const { path, search } = useLocation();
  let page;
  if (path === "/" || path === "/index.html") page = <QueryHistoryPage search={search} />;
  else if (path.startsWith("/queries/")) page = <QueryProfilePage key={path} path={path} />;
  else if (path.startsWith("/engines")) page = <RunsPage />;
  else if (path.startsWith("/history/")) page = <AppPage key={path.split("/").slice(0, 4).join("/")} path={path} />;
  else if (path.startsWith("/pipelines")) page = <PipelinesPage path={path} />;
  else if (path.startsWith("/tables")) page = <TablesPage path={path} />;
  else if (path.startsWith("/compare")) page = <ComparePage key={search} search={search} />;
  else if (path.startsWith("/dev/timeline")) page = <DevTimeline search={search} />;
  else if (path.startsWith("/query")) page = (
      <Suspense fallback={<Loading what="the query editor" />}>
        <ConsolePage />
      </Suspense>
    );
  else
    page = (
      <Empty title="Page not found">
        Nothing lives at {path}. <Link to="/" className="text-cool hover:underline">Go to runs</Link>.
      </Empty>
    );
  return <Shell path={path}>{page}</Shell>;
}

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <Routes />
  </StrictMode>,
);
