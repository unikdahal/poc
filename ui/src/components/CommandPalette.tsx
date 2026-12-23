import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { api, appBase, type RunRow } from "../api";
import { engineName, ms, when } from "../format";
import { searchQueries, statementPath, type QueryRow } from "../queries";
import { navigate } from "../router";
import { setThemePref, type ThemePref } from "../theme";

interface PaletteItem {
  id: string;
  group: "Navigation" | "Engines" | "Queries" | "Theme";
  title: string;
  subtitle?: string;
  badge?: string;
  run: () => void;
}

export function CommandPalette({
  open,
  consoleEnabled,
  onClose,
  onThemeChange,
}: {
  open: boolean;
  consoleEnabled: boolean;
  onClose: () => void;
  onThemeChange: (p: ThemePref) => void;
}) {
  const [query, setQuery] = useState("");
  const [idx, setIdx] = useState(0);
  const [runs, setRuns] = useState<RunRow[]>([]);
  const inputRef = useRef<HTMLInputElement | null>(null);

  // before the browser handles another key, so that no typed letter is lost
  useLayoutEffect(() => {
    if (!open) return;
    setQuery("");
    setIdx(0);
    inputRef.current?.focus();
  }, [open]);

  useEffect(() => {
    if (!open) return;
    let live = true;
    api
      .runs("", "", null, null, 60)
      .then((r) => live && setRuns(r))
      .catch(() => {});
    return () => {
      live = false;
    };
  }, [open]);

  // What is typed is looked up on the server too: engines by name, id, user,
  // tag or table over the whole listing, and the last day's SQL.
  const [found, setFound] = useState<{ q: string; runs: RunRow[]; queries: QueryRow[] }>({ q: "", runs: [], queries: [] });
  const text = query.trim();
  useEffect(() => {
    if (!open || text.length < 2) return;
    const c = new AbortController();
    const timer = window.setTimeout(async () => {
      const to = Date.now();
      const [runs, queries] = await Promise.all([
        api.runs(text, "", null, null, 12).catch(() => []),
        searchQueries({ q: text, from: to - 86_400_000, to, user: "", state: "", minDurationMs: 0, sort: "start", limit: 6 }, c.signal).then((r) => r.hits, () => []),
      ]);
      if (!c.signal.aborted) setFound({ q: text, runs, queries });
    }, 220);
    return () => {
      window.clearTimeout(timer);
      c.abort();
    };
  }, [open, text]);
  const pending = text.length >= 2 && found.q !== text;

  const items = useMemo<PaletteItem[]>(() => {
    const go = (to: string) => () => {
      onClose();
      navigate(to);
    };
    const navItems: PaletteItem[] = [
      { id: "nav-queries", group: "Navigation", title: "Query History", subtitle: "Browse all SQL statements across engines", badge: "g q", run: go("/") },
      { id: "nav-engines", group: "Navigation", title: "Engines & Runs", subtitle: "All Spark applications, costs, and findings", badge: "g e", run: go("/engines") },
      { id: "nav-tables", group: "Navigation", title: "Tables", subtitle: "Lakehouse lineage and table run history", badge: "g t", run: go("/tables") },
      { id: "nav-compare", group: "Navigation", title: "SQL compare", subtitle: "Compare statements and Comet coverage", badge: "g c", run: go("/compare") },
      { id: "nav-failures", group: "Navigation", title: "Failures", subtitle: "Investigate failed queries by reason", badge: "g f", run: go("/failures") },
      { id: "nav-sql", group: "Navigation", title: "SQL Analytics Console", subtitle: "Query the Parquet warehouse with DataFusion", badge: "g s", run: go("/query") },

    ];

    if (!consoleEnabled) navItems.splice(navItems.findIndex((it) => it.id === "nav-sql"), 1);
    const themeItems: PaletteItem[] = (["light", "dark", "system"] as ThemePref[]).map((t) => ({
      id: `theme-${t}`,
      group: "Theme",
      title: `Switch theme to ${t.charAt(0).toUpperCase() + t.slice(1)}`,
      run: () => {
        setThemePref(t);
        onThemeChange(t);
        onClose();
      },
    }));

    const known = new Map([...found.runs, ...runs].map((r) => [`${r.id}/${r.attemptId ?? ""}`, r]));
    const sortedRuns = [...known.values()].sort((a, b) => {
      const ar = !a.completed && !a.incomplete ? 1 : 0;
      const br = !b.completed && !b.incomplete ? 1 : 0;
      return br - ar;
    });
    const engineItems: PaletteItem[] = sortedRuns.map((r) => ({
      id: `run-${r.id}-${r.attemptId ?? ""}`,
      group: "Engines",
      title: engineName(r.name),
      subtitle: `${r.id} · ${r.user} · ${when(r.startTime)}`,
      badge: !r.completed && !r.incomplete ? "LIVE" : ms(r.duration),
      run: go(`/history/${appBase(r.id, r.attemptId)}/overview/`),
    }));

    const queryItems: PaletteItem[] = found.queries.map((h) => ({
      id: `query-${statementPath(h)}`,
      group: "Queries",
      title: h.snippet ? `${h.snippet.before}${h.snippet.match}${h.snippet.after}` : h.sqlHead.replace(/\s+/g, " "),
      subtitle: `${h.state.toLowerCase()} · ${h.user ?? h.sparkUser} · ${when(h.submitted)}`,
      badge: ms(h.durationMs),
      run: go(`/queries/${statementPath(h)}`),
    }));
    const fromServer = new Set(found.runs.map((r) => `run-${r.id}-${r.attemptId ?? ""}`));
    const q = query.trim().toLowerCase();
    if (!q) return [...navItems, ...engineItems.slice(0, 8), ...themeItems];
    const hit = (it: PaletteItem) => [it.title, it.subtitle ?? "", it.group].some((v) => v.toLowerCase().includes(q));
    return [
      ...navItems.filter(hit),
      // the server also matches tags and tables, which are not shown here
      ...engineItems.filter((it) => hit(it) || (found.q.toLowerCase() === q && fromServer.has(it.id))).slice(0, 10),
      ...(found.q.toLowerCase() === q ? queryItems : []),
      ...themeItems.filter(hit),
      { id: "search-history", group: "Queries", title: `Search query history for “${query.trim()}”`, run: go(`/?q=${encodeURIComponent(query.trim())}`) },
    ];
  }, [runs, found, query, onClose, onThemeChange, consoleEnabled]);

  useEffect(() => {
    setIdx(0);
  }, [query]);

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center pt-[12vh] px-4 bg-black/45 backdrop-blur-[2px]"
      onClick={onClose}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-label="Command palette"
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-xl rounded-xl border border-steel-3 bg-steel-0 shadow-2xl overflow-hidden"
      >
        <div className="flex items-center gap-2.5 px-4 py-3 border-b border-steel-2">
          <svg width="16" height="16" viewBox="0 0 16 16" className="text-mist shrink-0" aria-hidden>
            <circle cx="7" cy="7" r="4.8" fill="none" stroke="currentColor" strokeWidth="1.5" />
            <path d="M10.8 10.8L14 14" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
          </svg>
          <input
            ref={inputRef}
            type="text"
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Escape") {
                e.preventDefault();
                onClose();
              } else if (e.key === "ArrowDown") {
                e.preventDefault();
                setIdx((i) => (items.length ? (i + 1) % items.length : 0));
              } else if (e.key === "ArrowUp") {
                e.preventDefault();
                setIdx((i) => (items.length ? (i - 1 + items.length) % items.length : 0));
              } else if (e.key === "Enter" && items[idx]) {
                e.preventDefault();
                items[idx].run();
              }
            }}
            placeholder="Find an engine, SQL text, table or page…"
            className="flex-1 bg-transparent text-[14px] text-ink placeholder:text-faint outline-none"
          />
          {pending && <span role="status" aria-label="Searching" className="w-3.5 h-3.5 rounded-full border-2 border-steel-3 border-t-cool animate-spin" />}
          <kbd className="px-1.5 py-0.5 rounded border border-steel-2 bg-steel-1 text-[11px] text-mist code">
            Esc
          </kbd>
        </div>

        <div className="max-h-[52vh] overflow-y-auto py-1.5">
          {items.length === 0 ? (
            <div className="px-4 py-8 text-center text-[13px] text-mist">No matches for "{query}"</div>
          ) : (
            items.map((it, i) => {
              const showGroup = i === 0 || items[i - 1].group !== it.group;
              const active = i === idx;
              return (
                <div key={it.id}>
                  {showGroup && (
                    <div className="px-4 pt-2 pb-1 text-[10.5px] font-semibold uppercase tracking-wider text-faint">
                      {it.group}
                    </div>
                  )}
                  <button
                    type="button"
                    onMouseEnter={() => setIdx(i)}
                    onClick={it.run}
                    className={`w-full text-left px-4 py-2 flex items-center justify-between gap-3 transition-colors ${
                      active ? "bg-[var(--color-tint-cool)] text-ink" : "text-ink hover:bg-steel-1"
                    }`}
                  >
                    <div className="min-w-0">
                      <div className="text-[13.5px] font-medium truncate">{it.title}</div>
                      {it.subtitle && <div className="text-[11.5px] text-mist truncate">{it.subtitle}</div>}
                    </div>
                    {it.badge && (
                      <span className="shrink-0 px-1.5 py-0.5 rounded bg-steel-2/80 text-mist text-[11px] code num">
                        {it.badge}
                      </span>
                    )}
                  </button>
                </div>
              );
            })
          )}
        </div>

        <div className="px-4 py-2 border-t border-steel-2 bg-steel-1/70 flex items-center justify-between text-[11.5px] text-mist">
          <span>↑↓ navigate · ↵ open</span>
          <span>⌘K / Ctrl+K anytime</span>
        </div>
      </div>
    </div>
  );
}
