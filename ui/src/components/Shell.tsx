import { useEffect, useRef, useState, type ReactNode } from "react";
import { setThemePref, themePref, type ThemePref } from "../theme";
import { api } from "../api";
import { useLoad } from "../hooks";
import { Icon, type Glyph } from "./Icon";
import { Link } from "./ui";
import { navigate } from "../router";
import { bytes, count } from "../format";
import { CommandPalette } from "./CommandPalette";

const NAV: { to: string; label: string; key: string; icon: Glyph; match: (p: string) => boolean }[] = [
  { to: "/", label: "Queries", key: "q", icon: "queries", match: (p) => p === "/" || p === "/index.html" || p.startsWith("/queries/") },
  { to: "/engines", label: "Engines", key: "e", icon: "engines", match: (p) => p.startsWith("/engines") || p.startsWith("/history/") },
  { to: "/tables", label: "Tables", key: "t", icon: "tables", match: (p) => p.startsWith("/tables") },
  { to: "/compare", label: "SQL compare", key: "c", icon: "compare", match: (p) => p.startsWith("/compare") },
  { to: "/query", label: "SQL console", key: "s", icon: "sql", match: (p) => p.startsWith("/query") },
  { to: "/failures", label: "Failures", key: "f", icon: "alert", match: (p) => p.startsWith("/failures") },
];

const SHORTCUT_GROUPS: { title: string; items: { keys: string[]; label: string }[] }[] = [
  {
    title: "Navigation",
    items: [
      { keys: ["⌘", "K"], label: "Find engines, SQL, tables and pages" },
      { keys: ["g", "q"], label: "Go to Query history" },
      { keys: ["g", "e"], label: "Go to Engines" },
      { keys: ["g", "t"], label: "Go to Tables" },
      { keys: ["g", "c"], label: "Go to SQL compare" },
      { keys: ["g", "s"], label: "Go to SQL Console" },
      { keys: ["g", "f"], label: "Go to Failures" },
    ],
  },
  {
    title: "Query history and engines",
    items: [
      { keys: ["/"], label: "Focus the search input" },
      { keys: ["j", "k"], label: "Select next / previous row" },
      { keys: ["Enter"], label: "Open the selected query or engine" },
    ],
  },
  {
    title: "Query Plan & Timeline",
    items: [
      { keys: ["Scroll"], label: "Zoom DAG / Task Timeline" },
      { keys: ["Drag"], label: "Pan canvas" },
      { keys: ["Shift", "Scroll"], label: "Horizontal pan on Task Timeline" },
      { keys: ["?"], label: "Toggle this shortcuts guide" },
      { keys: ["Esc"], label: "Close modal or clear selection" },
    ],
  },
];

function ShortcutsModal({ open, onClose, consoleEnabled }: { open: boolean; consoleEnabled: boolean; onClose: () => void }) {
  if (!open) return null;
  return (
    <div
      className="fixed inset-0 z-50 bg-black/45 backdrop-blur-[2px] flex items-start justify-center pt-[12vh] px-4"
      onClick={onClose}
      role="dialog"
      aria-modal="true"
      aria-label="Keyboard shortcuts"
    >
      <div
        className="w-full max-w-lg rounded-xl border border-steel-2 bg-steel-0 shadow-2xl overflow-hidden"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between px-5 py-3.5 border-b border-steel-2">
          <h2 className="text-[14.5px] font-semibold">Keyboard shortcuts</h2>
          <button type="button" onClick={onClose} className="text-[12px] text-mist hover:text-ink px-2 py-0.5 rounded border border-steel-2">
            Esc
          </button>
        </div>
        <div className="p-5 space-y-5 max-h-[70vh] overflow-y-auto">
          {SHORTCUT_GROUPS.map((g) => (
            <div key={g.title}>
              <div className="text-[11px] uppercase tracking-wider text-mist font-semibold mb-2">{g.title}</div>
              <ul className="space-y-2">
                {g.items.filter((it) => consoleEnabled || it.label !== "Go to SQL Console").map((it) => (
                  <li key={it.label} className="flex items-center justify-between gap-4 text-[13px]">
                    <span className="text-ink">{it.label}</span>
                    <span className="flex items-center gap-1 shrink-0">
                      {it.keys.map((k) => (
                        <kbd key={k} className="px-1.5 py-0.5 rounded bg-steel-1 border border-steel-2 text-[11px] code text-mist">
                          {k}
                        </kbd>
                      ))}
                    </span>
                  </li>
                ))}
              </ul>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

function Mark() {
  return (
    <svg width="28" height="30" viewBox="0 0 28 30" aria-hidden>
      <path fill="#ff754a" d="M13 0c1 8-10 10-10 19a11 11 0 0 0 22 0C25 12 20 5 13 0Z" />
      <path fill="#ffbd6a" d="M14 11c0 5-6 6-6 12a6 6 0 1 0 12 0c0-4-2-8-6-12Z" />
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

function ThemeSwitch({ pref, onChange }: { pref: ThemePref; onChange: (p: ThemePref) => void }) {
  return (
    <div role="radiogroup" aria-label="Colour theme" className="flex items-center rounded-md border border-steel-2 bg-steel-1 p-0.5">
      {THEMES.map((t) => (
        <button
          key={t.id}
          role="radio"
          aria-checked={pref === t.id}
          title={t.label}
          aria-label={t.label}
          onClick={() => {
            setThemePref(t.id);
            onChange(t.id);
          }}
          className={`w-7 h-6 grid place-items-center rounded transition-colors ${
            pref === t.id ? "bg-steel-0 text-ink shadow-xs" : "text-mist hover:text-ink"
          }`}
        >
          <svg width="15" height="15" viewBox="0 0 16 16" aria-hidden>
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
  const status = useLoad(api.status, []);
  const consoleEnabled = status.data?.warehouseEnabled !== false;
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);
  const [pref, setPref] = useState<ThemePref>(themePref());
  const gPressed = useRef(0);

  // Global keyboard shortcuts: Cmd/Ctrl+K for palette, ? for shortcuts guide, g+<key> for quick navigation
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if (document.querySelector("dialog[open]")) return;
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setShortcutsOpen(false);
        setPaletteOpen((v) => !v);
        return;
      }
      if (e.key === "Escape") {
        setShortcutsOpen(false);
        return;
      }
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || (e.target as HTMLElement | null)?.isContentEditable) {
        return;
      }
      if (e.key === "?" && !e.metaKey && !e.ctrlKey && !e.altKey) {
        e.preventDefault();
        setPaletteOpen(false);
        setShortcutsOpen((v) => !v);
        return;
      }
      const now = Date.now();
      if (e.key === "g" && !e.metaKey && !e.ctrlKey && !e.altKey) {
        gPressed.current = now;
        return;
      }
      if (now - gPressed.current < 800) {
        const target = NAV.find((n) => n.key === e.key.toLowerCase());
        if (target && (consoleEnabled || target.key !== "s")) {
          e.preventDefault();
          gPressed.current = 0;
          navigate(target.to);
        }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [consoleEnabled]);

  const s = status.data as {
    applications?: number;
    indexedApplications?: number;
    indexQueue?: number;
    liveTails?: number;
    listingRead?: number;
    listingToRead?: number;
    rssBytes?: number;
    diskPressure?: boolean;
    availableBytes?: number;
    queryIndexBytes?: number;
    queryEvictions?: number;
    indexProblemCount?: number;
    indexProblems?: { appId: string; attemptId: string | null; error: string; failures: number; nextTry: number }[];
    scanError?: string | null;
  } | null;

  const [collapsed, setCollapsed] = useState(() => {
    try {
      return localStorage.getItem("ember.sidebar") === "collapsed";
    } catch {
      return false;
    }
  });
  const toggleSidebar = () => {
    setCollapsed(!collapsed);
    try {
      localStorage.setItem("ember.sidebar", collapsed ? "open" : "collapsed");
    } catch {
      /* storage unavailable: applies to this page only */
    }
  };
  const current = NAV.find((n) => n.match(path));
  useEffect(() => {
    if (window.matchMedia("(max-width: 700px)").matches) {
      document.querySelector(".sidebar [aria-current]")?.scrollIntoView({ block: "nearest", inline: "nearest" });
    }
  }, [current, consoleEnabled]);
  const scanning = (s?.listingRead ?? 0) < (s?.listingToRead ?? 0);
  // follow the first scan and indexing to their end, then stay quiet
  const busy = scanning || Boolean(s?.indexQueue);
  useEffect(() => {
    if (!busy || status.loading) return;
    const timer = window.setTimeout(() => document.visibilityState === "visible" && status.reload(), 3000);
    return () => window.clearTimeout(timer);
  });
  const problems = s?.indexProblemCount ?? 0;
  const health = status.error ? "Disconnected" : !s ? "Connecting…" : s.diskPressure ? "Index paused · disk low" : scanning
    ? `Scanning ${count(s.listingRead ?? 0)}/${count(s.listingToRead ?? 0)}`
    : s.indexQueue ? `Indexing ${count(s.indexQueue)}` : s.scanError ? "Log directory error" : "Connected";

  return (
    <div className="workspace" data-collapsed={collapsed}>
      <a href="#content" className="skip-link">Skip to content</a>
      <aside className="sidebar">
        <Link to="/" className="brand" title="Ember home"><Mark /><span>Ember</span></Link>
        <nav aria-label="Main">
          {NAV.filter((n) => consoleEnabled || n.key !== "s").map((n, i) => (
            <div key={n.key}>
              {(i === 0 || i === 3) && <div className="nav-heading">{i === 0 ? "Workspace" : "Tools"}</div>}
              <Link to={n.to} current={n === current} className="nav-link" title={n.label}>
                <Icon name={n.icon} size={18} /><span>{n.label}</span>
              </Link>
            </div>
          ))}
        </nav>
        <div className="nav-bottom">
          <section className="server-state" aria-label="Index status">
            <strong><i className={status.error || s?.diskPressure || s?.scanError ? "bg-fail" : s ? "bg-emerald-400" : "bg-mist"} />{health}<button className="ml-auto" disabled={status.loading} aria-label="Refresh index status" onClick={status.reload}><Icon name="refresh" size={13} /></button></strong>
            {s && <dl>
              <div><dt>Indexed</dt><dd>{count(s.indexedApplications ?? 0)}</dd></div>
              {s.queryIndexBytes != null && <div><dt>SQL index</dt><dd>{bytes(s.queryIndexBytes)}</dd></div>}
              {s.availableBytes != null && <div><dt>Disk free</dt><dd>{bytes(s.availableBytes)}</dd></div>}
              {!!s.queryEvictions && <div title="Statement files evicted by the disk quota since startup"><dt>Evictions</dt><dd>{count(s.queryEvictions)}</dd></div>}
              {problems > 0 && <div className="text-[#ffb4a6]" title={(s.indexProblems ?? []).map((p) => `${p.appId}: ${p.error} (tried ${p.failures}×)`).join("\n") || undefined}><dt>Not indexed</dt><dd>{count(problems)}</dd></div>}
              {s.scanError && <div className="text-[#ffb4a6]"><dt className="break-words min-w-0">{s.scanError}</dt></div>}
              {s.rssBytes != null && <div><dt>Server RSS</dt><dd>{bytes(s.rssBytes)}</dd></div>}
            </dl>}
          </section>
          <button className="nav-link" title="Keyboard shortcuts" onClick={() => setShortcutsOpen(true)}>
            <Icon name="keys" /><span>Shortcuts</span><kbd>?</kbd>
          </button>
        </div>
      </aside>
      <div className="min-w-0">
        <header className="app-bar">
          <button className="icon-button sidebar-toggle" aria-label="Toggle sidebar" aria-expanded={!collapsed} onClick={toggleSidebar}><Icon name="panel" /></button>
          <span className="crumb">Spark history</span>
          {current && <Link to={current.to} className="font-semibold">{current.label}</Link>}
          <button className="jump" onClick={() => setPaletteOpen(true)} aria-label="Open command palette">
            <Icon name="search" size={15} /><span>Jump to…</span><kbd>{/Mac|iPhone|iPad/.test(navigator.platform) ? "⌘ K" : "Ctrl K"}</kbd>
          </button>
          <ThemeSwitch pref={pref} onChange={setPref} />
        </header>
        <main id="content" tabIndex={-1} className={FULL_BLEED(path) ? "" : "page-body"}>{children}</main>
      </div>
      {paletteOpen && <CommandPalette open consoleEnabled={consoleEnabled} onClose={() => setPaletteOpen(false)} onThemeChange={setPref} />}
      <ShortcutsModal consoleEnabled={consoleEnabled} open={shortcutsOpen} onClose={() => setShortcutsOpen(false)} />
    </div>
  );
}
