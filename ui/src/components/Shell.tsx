import type { ReactNode } from "react";
import { api } from "../api";
import { useLoad } from "../hooks";
import { Link } from "./ui";
import { withBase } from "../router";

const NAV = [
  { to: "/", label: "Queries", match: (p: string) => p === "/" || p.startsWith("/queries") },
  { to: "/engines", label: "Engines", match: (p: string) => p.startsWith("/engines") || p.startsWith("/history") },
  { to: "/tables", label: "Tables", match: (p: string) => p.startsWith("/tables") || p.startsWith("/pipelines") },
  { to: "/compare", label: "Compare", match: (p: string) => p.startsWith("/compare") },
  { to: "/query", label: "SQL", match: (p: string) => p.startsWith("/query") },
];

function Mark() {
  return (
    <svg width="20" height="20" viewBox="0 0 16 16" aria-hidden>
      <rect x="2" y="9" width="2.5" height="5" rx="0.6" fill="#f2b35c" />
      <rect x="6.75" y="5" width="2.5" height="9" rx="0.6" fill="#e3762d" />
      <rect x="11.5" y="2" width="2.5" height="12" rx="0.6" fill="#c4421b" />
    </svg>
  );
}

/** Pages that manage their own scrolling and padding. */
const FULL_BLEED = (p: string) => p === "/" || p === "/index.html";

export function Shell({ path, children }: { path: string; children: ReactNode }) {
  const status = useLoad(api.status, [], 5000);
  const s = status.data as { applications?: number; indexedApplications?: number; indexQueue?: number; liveTails?: number } | null;
  return (
    <div className="min-h-full flex flex-col">
      <header className="h-[52px] shrink-0 border-b border-steel-2 bg-steel-0 flex items-center px-5 gap-6 sticky top-0 z-30">
        <Link to="/" className="flex items-center gap-2">
          <Mark />
          <span className="text-[15.5px] font-semibold tracking-tight">Ember</span>
        </Link>
        <nav aria-label="Main">
          <ul className="flex gap-1">
            {NAV.map((n) => {
              const active = n.match(path);
              return (
                <li key={n.to}>
                  <Link to={n.to} className={`px-3 py-1.5 rounded-md text-[13.5px] ${active ? "bg-steel-1 text-ink font-medium" : "text-mist hover:text-ink"}`}>
                    {n.label}
                  </Link>
                </li>
              );
            })}
          </ul>
        </nav>
        <div className="ml-auto flex items-center gap-5 text-[12.5px] text-mist num">
          {s ? (
            (s.indexQueue ?? 0) > 0 ? (
              <span>Indexing {s.indexQueue} engines…</span>
            ) : (
              <span>{s.indexedApplications ?? 0} engines indexed</span>
            )
          ) : (
            <span>Connecting…</span>
          )}
          {(s?.liveTails ?? 0) > 0 && (
            <span className="flex items-center gap-1.5">
              <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" aria-hidden />
              {s!.liveTails} running
            </span>
          )}
          <a href={withBase("/classic/")} className="hover:text-ink">
            Classic Spark UI
          </a>
        </div>
      </header>
      {FULL_BLEED(path) ? <main className="flex-1 min-w-0">{children}</main> : <main className="flex-1 min-w-0 px-8 py-7">{children}</main>}
    </div>
  );
}
