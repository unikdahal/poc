import { useEffect, useState } from "react";

// Minimal client-side router: the server returns index.html for every UI path.
//
// Behind a reverse proxy (spark.ui.proxyBase) the server injects the prefix
// as window.__EMBER_BASE__; routes inside the app never carry it, and every
// URL that leaves the app (history, links, fetches) goes through withBase.
export const BASE: string = ((window as unknown as { __EMBER_BASE__?: string }).__EMBER_BASE__ ?? "").replace(/\/+$/, "");

export function withBase(to: string) {
  return to.startsWith("/") ? BASE + to : to;
}

function appPath(pathname: string) {
  if (!BASE) return pathname;
  if (pathname === BASE) return "/";
  return pathname.startsWith(BASE + "/") ? pathname.slice(BASE.length) : pathname;
}

export function navigate(to: string, replace = false) {
  if (replace) history.replaceState(null, "", withBase(to));
  else history.pushState(null, "", withBase(to));
  window.dispatchEvent(new PopStateEvent("popstate"));
  window.scrollTo(0, 0);
}

export function useLocation() {
  const [loc, setLoc] = useState(() => ({ path: appPath(location.pathname), search: location.search }));
  useEffect(() => {
    const on = () => setLoc({ path: appPath(location.pathname), search: location.search });
    window.addEventListener("popstate", on);
    return () => window.removeEventListener("popstate", on);
  }, []);
  return loc;
}

export function onLinkClick(e: React.MouseEvent, to: string) {
  if (e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return;
  e.preventDefault();
  navigate(to);
}
