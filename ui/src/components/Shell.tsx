import { useEffect, useRef, useState, type ReactNode } from "react";
import { setThemePref, themePref, type ThemePref } from "../theme";
import { api } from "../api";
import { useLoad } from "../hooks";
import { Link } from "./ui";
import { navigate } from "../router";
import { bytes, count } from "../format";
import { CommandPalette } from "./CommandPalette";

const NAV = [
  { to: "/", label: "Queries", key: "q", match: (p: string) => p === "/" || p.startsWith("/queries") },
  { to: "/engines", label: "Engines", key: "e", match: (p: string) => p.startsWith("/engines") || p.startsWith("/history") },
  { to: "/tables", label: "Tables", key: "t", match: (p: string) => p.startsWith("/tables") || p.startsWith("/pipelines") },
  { to: "/compare", label: "Compare", key: "c", match: (p: string) => p.startsWith("/compare") },
  { to: "/query", label: "SQL", key: "s", match: (p: string) => p.startsWith("/query") },
];

const SHORTCUT_GROUPS: { title: string; items: { keys: string[]; label: string }[] }[] = [
  {
    title: "Navigation",
    items: [
      { keys: ["⌘", "K"], label: "Open command palette (engines, routes, theme)" },
      { keys: ["g", "q"], label: "Go to Live Query Stream" },
      { keys: ["g", "e"], label: "Go to Engines" },
      { keys: ["g", "t"], label: "Go to Tables & Pipelines" },
      { keys: ["g", "c"], label: "Go to Compare Engines" },
      { keys: ["g", "s"], label: "Go to SQL Console" },
    ],
  },
  {
    title: "Live Query Stream",
    items: [
      { keys: ["/"], label: "Focus SQL search input" },
      { keys: ["j", "k"], label: "Select next / previous query" },
      { keys: ["Enter"], label: "Open selected query profile & DAG" },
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

function ShortcutsModal({ open, onClose }: { open: boolean; onClose: () => void }) {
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
                {g.items.map((it) => (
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
    <svg width="20" height="20" viewBox="0 0 16 16" aria-hidden>
      <rect x="2" y="9" width="2.5" height="5" rx="0.8" fill="#f2b35c" />
      <rect x="6.75" y="5" width="2.5" height="9" rx="0.8" fill="#e3762d" />
      <rect x="11.5" y="2" width="2.5" height="12" rx="0.8" fill="#c4421b" />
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
  const status = useLoad(api.status, [], 5000);
  const [paletteOpen, setPaletteOpen] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);
  const [pref, setPref] = useState<ThemePref>(themePref());
  const gPressed = useRef(0);

  // Global keyboard shortcuts: Cmd/Ctrl+K for palette, ? for shortcuts guide, g+<key> for quick navigation
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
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
        if (target) {
          e.preventDefault();
          gPressed.current = 0;
          navigate(target.to);
        }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const s = status.data as {
    applications?: number;
    indexedApplications?: number;
    indexQueue?: number;
    liveTails?: number;
    listingRead?: number;
    listingToRead?: number;
    rssBytes?: number;
  } | null;

  return (
    <div className="min-h-full flex flex-col">
      <header className="h-[54px] shrink-0 border-b border-steel-2 bg-steel-0/92 backdrop-blur-md flex items-center px-5 gap-5 sticky top-0 z-30">
        <Link to="/" className="flex items-center gap-2 shrink-0">
          <Mark />
          <span className="text-[15.5px] font-semibold tracking-tight">Ember</span>
        </Link>

        <nav aria-label="Main">
          <ul className="flex gap-1">
            {NAV.map((n) => {
              const active = n.match(path);
              return (
                <li key={n.to}>
                  <Link
                    to={n.to}
                    className={`px-3 py-1.5 rounded-md text-[13.5px] transition-colors ${
                      active
                        ? "bg-steel-2/85 text-ink font-semibold"
                        : "text-mist hover:text-ink hover:bg-steel-1"
                    }`}
                  >
                    {n.label}
                  </Link>
                </li>
              );
            })}
          </ul>
        </nav>

        <div className="ml-auto flex items-center gap-2.5 text-[12px] text-mist num">
          {/* Command palette launcher */}
          <button
            type="button"
            onClick={() => setPaletteOpen(true)}
            className="hidden md:inline-flex items-center gap-2 px-2.5 py-1 rounded-md border border-steel-2 bg-steel-1 hover:border-steel-3 text-mist hover:text-ink transition-colors"
            title="Open command palette (⌘K / Ctrl+K)"
          >
            <svg width="13" height="13" viewBox="0 0 16 16" aria-hidden>
              <circle cx="7" cy="7" r="4.8" fill="none" stroke="currentColor" strokeWidth="1.6" />
              <path d="M10.8 10.8L14 14" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" />
            </svg>
            <span>Jump…</span>
            <kbd className="px-1 py-0.2 rounded bg-steel-0 border border-steel-2 text-[10.5px] code">⌘K</kbd>
          </button>

          {/* Live status & RSS pill */}
          <div className="hidden xl:flex items-center gap-2.5 px-2.5 py-1 rounded-md bg-steel-1 border border-steel-2">
            {s ? (
              (s.listingToRead ?? 0) > 0 && (s.listingRead ?? 0) < (s.listingToRead ?? 0) ? (
                <span>
                  Scanning {count(s.listingRead ?? 0)}/{count(s.listingToRead ?? 0)}…
                </span>
              ) : (s.indexQueue ?? 0) > 0 ? (
                <span>Indexing {s.indexQueue}…</span>
              ) : (
                <span>{count(s.indexedApplications ?? 0)} indexed</span>
              )
            ) : (
              <span>Connecting…</span>
            )}
            {(s?.liveTails ?? 0) > 0 && (
              <span className="inline-flex items-center gap-1.5 text-run font-medium">
                <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" aria-hidden />
                {s!.liveTails} live
              </span>
            )}
            {s?.rssBytes != null && (
              <span className="text-faint border-l border-steel-2 pl-2" title="Ember server process RSS memory">
                RSS {bytes(s.rssBytes)}
              </span>
            )}
          </div>

          <button
            type="button"
            onClick={() => setShortcutsOpen(true)}
            className="hidden sm:grid w-7 h-7 place-items-center rounded-md border border-steel-2 bg-steel-1 hover:border-steel-3 text-mist hover:text-ink code text-[12px]"
            title="Keyboard shortcuts (?)"
            aria-label="Keyboard shortcuts"
          >
            ?
          </button>

          <ThemeSwitch pref={pref} onChange={setPref} />
        </div>
      </header>

      {FULL_BLEED(path) ? (
        <main className="flex-1 min-w-0 bg-steel-0">{children}</main>
      ) : (
        <main className="flex-1 min-w-0 px-6 lg:px-8 py-6">{children}</main>
      )}

      <CommandPalette open={paletteOpen} onClose={() => setPaletteOpen(false)} onThemeChange={setPref} />
      <ShortcutsModal open={shortcutsOpen} onClose={() => setShortcutsOpen(false)} />
    </div>
  );
}
