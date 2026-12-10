import type { ReactNode } from "react";
import { api } from "../api";
import { useLoad } from "../hooks";
import { Link } from "./ui";

const NAV = [
  { to: "/", label: "Runs", match: (p: string) => p === "/" || p.startsWith("/history") },
  { to: "/pipelines", label: "Pipelines", match: (p: string) => p.startsWith("/pipelines") },
  { to: "/tables", label: "Tables", match: (p: string) => p.startsWith("/tables") },
  { to: "/compare", label: "Compare", match: (p: string) => p.startsWith("/compare") },
  { to: "/query", label: "Query", match: (p: string) => p.startsWith("/query") },
];

function Mark() {
  // three bars at rising heat: the product's mark
  return (
    <svg width="22" height="22" viewBox="0 0 16 16" aria-hidden>
      <rect x="2" y="9" width="2.5" height="5" fill="#b6353f" />
      <rect x="6.75" y="5" width="2.5" height="9" fill="#ea7426" />
      <rect x="11.5" y="2" width="2.5" height="12" fill="#ffd486" />
    </svg>
  );
}

export function Shell({ path, children }: { path: string; children: ReactNode }) {
  const status = useLoad(api.status, [], 5000);
  const s = status.data as { applications?: number; indexedApplications?: number; indexQueue?: number; liveTails?: number } | null;
  return (
    <div className="flex min-h-full">
      <nav aria-label="Main" className="w-52 shrink-0 border-r border-steel-2 bg-steel-1 flex flex-col sticky top-0 h-screen">
        <Link to="/" className="flex items-center gap-2.5 px-5 pt-5 pb-6">
          <Mark />
          <span className="text-[17px] font-semibold tracking-tight">Ember</span>
        </Link>
        <ul className="px-2 space-y-0.5">
          {NAV.map((n) => {
            const active = n.match(path);
            return (
              <li key={n.to}>
                <Link
                  to={n.to}
                  className={`block px-3 py-1.5 rounded-md ${active ? "bg-steel-2 text-ink" : "text-mist hover:text-ink"}`}
                >
                  {n.label}
                </Link>
              </li>
            );
          })}
        </ul>
        <div className="mt-auto px-5 py-4 text-[12.5px] text-mist leading-relaxed border-t border-steel-2">
          {s ? (
            <>
              <div className="num">{s.applications ?? 0} runs in the log directory</div>
              {(s.indexQueue ?? 0) > 0 ? (
                <div className="num text-heat-4">Analysing {s.indexQueue} more…</div>
              ) : (
                <div className="num">{s.indexedApplications ?? 0} analysed</div>
              )}
              {(s.liveTails ?? 0) > 0 && <div className="num">{s.liveTails} running now</div>}
            </>
          ) : (
            <div>Connecting…</div>
          )}
          <a href="/classic/" className="block mt-2 hover:text-ink">
            Classic Spark UI
          </a>
        </div>
      </nav>
      <main className="flex-1 min-w-0 px-8 py-7">{children}</main>
    </div>
  );
}
