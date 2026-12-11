import { useState, type ReactNode } from "react";
import { setThemePref, themePref, type ThemePref } from "../theme";
import { api } from "../api";
import { useLoad } from "../hooks";
import { Link } from "./ui";
import { withBase } from "../router";
import { count } from "../format";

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

const THEMES: { id: ThemePref; label: string; icon: ReactNode }[] = [
  {
    id: "light",
    label: "Light",
    icon: (
      <g>
        <circle cx="8" cy="8" r="3" fill="none" stroke="currentColor" strokeWidth="1.4" />
        {[0, 45, 90, 135, 180, 225, 270, 315].map((a) => (
          <line key={a} x1="8" y1="1.6" x2="8" y2="3" stroke="currentColor" strokeWidth="1.4" strokeLinecap="round" transform={`rotate(${a} 8 8)`} />
        ))}
      </g>
    ),
  },
  { id: "dark", label: "Dark", icon: <path d="M10.8 2.4a5.8 5.8 0 1 0 2.8 8.9A4.8 4.8 0 0 1 10.8 2.4z" fill="none" stroke="currentColor" strokeWidth="1.4" strokeLinejoin="round" /> },
  {
    id: "system",
    label: "Match system",
    icon: (
      <g fill="none" stroke="currentColor" strokeWidth="1.4">
        <rect x="1.8" y="2.6" width="12.4" height="8.4" rx="1.2" />
        <path d="M5.5 13.6h5" strokeLinecap="round" />
      </g>
    ),
  },
];

function ThemeSwitch() {
  const [pref, setPref] = useState<ThemePref>(themePref());
  return (
    <div role="radiogroup" aria-label="Colour theme" className="flex items-center rounded-md border border-steel-2 p-0.5">
      {THEMES.map((t) => (
        <button
          key={t.id}
          role="radio"
          aria-checked={pref === t.id}
          title={t.label}
          aria-label={t.label}
          onClick={() => {
            setThemePref(t.id);
            setPref(t.id);
          }}
          className={`w-7 h-6 grid place-items-center rounded ${pref === t.id ? "bg-steel-2 text-ink" : "text-mist hover:text-ink"}`}
        >
          <svg width="16" height="16" viewBox="0 0 16 16" aria-hidden>
            {t.icon}
          </svg>
        </button>
      ))}
    </div>
  );
}

/** Pages that manage their own scrolling and padding. */
const FULL_BLEED = (p: string) => p === "/" || p === "/index.html";

export function Shell({ path, children }: { path: string; children: ReactNode }) {
  const status = useLoad(api.status, [], 5000);
  const s = status.data as { applications?: number; indexedApplications?: number; indexQueue?: number; liveTails?: number; listingRead?: number; listingToRead?: number } | null;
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
            (s.listingToRead ?? 0) > 0 && (s.listingRead ?? 0) < (s.listingToRead ?? 0) ? (
              <span>
                Reading logs {count(s.listingRead ?? 0)} of {count(s.listingToRead ?? 0)}…
              </span>
            ) : (s.indexQueue ?? 0) > 0 ? (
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
          <ThemeSwitch />
        </div>
      </header>
      {FULL_BLEED(path) ? <main className="flex-1 min-w-0">{children}</main> : <main className="flex-1 min-w-0 px-8 py-7">{children}</main>}
    </div>
  );
}
