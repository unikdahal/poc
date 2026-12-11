import { useEffect, useMemo, useRef, useState } from "react";
import { getStatement, SearchUnavailable, searchQueries, statementPath, type QueryDetail, type QueryRow, type QuerySearch } from "../queries";
import { bytes, count, errorParts, ms, tableName, usd } from "../format";
import { navigate } from "../router";
import { appBase, clearApiCache } from "../api";
import { CopyButton } from "../components/ui";
import { SqlHighlight } from "../components/SqlHighlight";
import { clampWindow, makePresetWindow, MAX_WINDOW_MS, TimeWindowPicker, type TimeWindow } from "../components/TimeWindowPicker";

function hhmm(t: number) {
  return new Date(t).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", hour12: false });
}

function clock(t: number) {
  return new Date(t).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
}

const STATE_LABEL: Record<string, string> = { FINISHED: "Succeeded", FAILED: "Failed", RUNNING: "Running", CANCELED: "Cancelled", INCOMPLETE: "Incomplete" };

export function StateDot({ state }: { state: string }) {
  const c = state === "FAILED" ? "var(--color-fail)" : state === "RUNNING" ? "var(--color-run)" : state === "FINISHED" ? "var(--color-ok)" : "var(--color-mist)";
  return (
    <span className="inline-flex items-center" title={STATE_LABEL[state] ?? state}>
      <span
        aria-hidden
        className={`inline-block w-2 h-2 rounded-full ${state === "RUNNING" ? "animate-pulse" : ""}`}
        style={{ background: state === "FINISHED" ? "transparent" : c, boxShadow: state === "FINISHED" ? `inset 0 0 0 1.5px ${c}` : undefined }}
      />
      <span className="sr-only">{STATE_LABEL[state] ?? state}</span>
    </span>
  );
}

/** Engine ids are long; show the part that tells engines apart. */
export function engineLabel(id: string) {
  const app = id.match(/^application_\d+_(\d+)$/);
  if (app) return `app …${app[1]}`;
  return id.replace(/^(spark-|local-)/, "").slice(0, 12);
}

/** Syntax-highlighted first lines of a statement, or the highlighted passage around a search match. */
function SqlLines({ sql, lines = 2, snippet }: { sql: string; lines?: number; snippet?: QueryRow["snippet"] }) {
  if (snippet) {
    return (
      <span className="code whitespace-pre-wrap break-words">
        {snippet.before}
        <mark className="bg-mark text-ink rounded-[2px] px-[1px]">{snippet.match}</mark>
        {snippet.after}
      </span>
    );
  }
  const text = sql.split("\n").slice(0, lines).join("\n");
  return <SqlHighlight sql={text} maxChars={420} className="whitespace-pre-wrap break-words line-clamp-2" />;
}

function durationColor(d: number, max: number) {
  const t = Math.min(1, Math.log10(1 + d / 1000) / Math.log10(1 + max / 1000));
  if (t < 0.35) return "var(--color-steel-3)";
  if (t < 0.6) return "#f2b35c";
  if (t < 0.8) return "#e3762d";
  return "#c4421b";
}

// ------------------------------------------------------------- window histogram

/** Adaptive query-rate histogram for any <=24h [from, to) slot; drag to zoom into a sub-slot. */
function WindowHistogram({
  from,
  to,
  hist,
  onZoom,
}: {
  from: number;
  to: number;
  hist: { binMs: number; ok: number[]; failed: number[] } | null;
  onZoom: (a: number, b: number) => void;
}) {
  const ok = hist?.ok ?? [];
  const bad = hist?.failed ?? [];
  const bins = Math.max(1, ok.length);
  const max = Math.max(1, ...ok.map((v, i) => v + (bad[i] ?? 0)));
  const span = Math.max(60_000, to - from);
  const binMs = hist?.binMs ?? span / bins;

  const ref = useRef<SVGSVGElement>(null);
  const [drag, setDrag] = useState<[number, number] | null>(null);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const W = 1000;
  const H = 54;
  const x = (t: number) => ((t - from) / span) * W;
  const tAt = (clientX: number) => {
    const r = ref.current!.getBoundingClientRect();
    const f = Math.min(1, Math.max(0, (clientX - r.left) / r.width));
    return from + f * span;
  };

  const sel = drag ? [Math.min(...drag), Math.max(...drag)] : null;
  const ticks = [0, 0.25, 0.5, 0.75, 1];
  const hoveredOk = hoverIdx != null ? (ok[hoverIdx] ?? 0) : 0;
  const hoveredBad = hoverIdx != null ? (bad[hoverIdx] ?? 0) : 0;
  const hoveredStart = hoverIdx != null ? from + hoverIdx * binMs : 0;

  return (
    <div className="select-none relative">
      <div className="flex items-center justify-between text-[11px] text-mist mb-1 h-4">
        <span>
          {hoverIdx != null ? (
            <span className="num text-ink font-medium">
              {hhmm(hoveredStart)}–{hhmm(hoveredStart + binMs)} · {count(hoveredOk + hoveredBad)} queries
              {hoveredBad > 0 && <span className="text-fail ml-1.5">({count(hoveredBad)} failed)</span>}
            </span>
          ) : (
            <span>Query volume across slot · drag to zoom in</span>
          )}
        </span>
        <span className="flex items-center gap-3">
          <span className="inline-flex items-center gap-1">
            <span className="w-2 h-2 rounded-[2px] bg-cool/75" /> Succeeded
          </span>
          <span className="inline-flex items-center gap-1">
            <span className="w-2 h-2 rounded-[2px] bg-fail" /> Failed
          </span>
        </span>
      </div>
      <svg
        ref={ref}
        viewBox={`0 0 ${W} ${H + 16}`}
        preserveAspectRatio="none"
        className="w-full h-[68px] cursor-crosshair"
        role="img"
        aria-label="Statements per time bucket; drag to zoom into a narrower slot"
        onMouseDown={(e) => {
          const t = tAt(e.clientX);
          setDrag([t, t]);
        }}
        onMouseMove={(e) => {
          const t = tAt(e.clientX);
          if (drag) setDrag([drag[0], t]);
          const idx = Math.min(bins - 1, Math.max(0, Math.floor((t - from) / binMs)));
          setHoverIdx(ok.length > 0 ? idx : null);
        }}
        onMouseUp={() => {
          if (drag) {
            const a = Math.min(...drag);
            const b = Math.max(...drag);
            if (b - a >= 60_000) onZoom(a, b);
          }
          setDrag(null);
        }}
        onMouseLeave={() => {
          setDrag(null);
          setHoverIdx(null);
        }}
      >
        {sel && <rect x={x(sel[0])} y={0} width={Math.max(2, x(sel[1]) - x(sel[0]))} height={H} fill="var(--color-tint-cool)" />}
        {ok.map((v, i) => {
          const b = bad[i] ?? 0;
          const total = v + b;
          const h = total > 0 ? Math.max(3, (total / max) * (H - 4)) : 0;
          const hb = b > 0 ? Math.max(2, (b / max) * (H - 4)) : 0;
          const bx = (i * W) / bins + 0.8;
          const bw = Math.max(1.5, W / bins - 1.6);
          const isHover = hoverIdx === i;
          return (
            <g key={i} opacity={hoverIdx == null || isHover ? 1 : 0.65}>
              {h - hb > 0 && <rect x={bx} y={H - h} width={bw} height={Math.max(0, h - hb)} rx={1.2} fill="var(--color-cool)" opacity={isHover ? 0.95 : 0.72} />}
              {hb > 0 && <rect x={bx} y={H - hb} width={bw} height={hb} rx={1.2} fill="var(--color-fail)" />}
            </g>
          );
        })}
        <line x1={0} x2={W} y1={H + 0.5} y2={H + 0.5} stroke="var(--color-steel-3)" />
        {ticks.map((f) => {
          const t = from + f * span;
          const anchor = f === 0 ? "start" : f === 1 ? "end" : "middle";
          return (
            <text
              key={f}
              x={f === 0 ? 2 : f === 1 ? W - 2 : f * W}
              y={H + 13}
              textAnchor={anchor}
              fontSize={10.5}
              fill="var(--color-mist)"
              fontFamily="inherit"
              style={{ fontVariantNumeric: "tabular-nums" }}
            >
              {hhmm(t)}
            </text>
          );
        })}
      </svg>
    </div>
  );
}

// ------------------------------------------------------------- detail panel

/** The root cause first; Spark's full message and stack trace on request. */
export function ErrorBox({ message, className = "", title = "Error" }: { message: string; className?: string; title?: string }) {
  const { summary, detail } = errorParts(message);
  return (
    <div className={`rounded-md border border-[var(--color-line-fail)] bg-[var(--color-tint-fail)] px-3 py-2.5 text-[13px] text-[var(--color-ink-fail)] ${className}`}>
      <div className="font-medium mb-0.5">{title}</div>
      <div className="code text-[12.5px] break-words">{summary}</div>
      {detail && (
        <details className="mt-1.5">
          <summary className="cursor-pointer text-[12.5px]">Full message</summary>
          <pre className="code text-[11.5px] whitespace-pre-wrap break-words mt-1 max-h-[280px] overflow-auto">{detail}</pre>
        </details>
      )}
    </div>
  );
}

function Detail({
  row,
  onClose,
  onFilterEngine,
  onFilterFp,
}: {
  row: QueryRow;
  onClose: () => void;
  onFilterEngine: (appId: string) => void;
  onFilterFp: (fp: string) => void;
}) {
  const [full, setFull] = useState<QueryDetail | null>(null);
  useEffect(() => {
    let live = true;
    setFull(null);
    getStatement(row, false).then((d) => live && setFull(d), () => {});
    return () => {
      live = false;
    };
  }, [row]);
  const sql = full?.sql ?? row.sqlHead;
  const stats: [string, string][] = [
    ["Started", clock(row.submitted)],
    ["Duration", row.durationMs != null ? ms(row.durationMs) : "running…"],
    ["Read", bytes(row.inputBytes)],
    ["Rows read", count(row.inputRecords)],
    ["Shuffled", bytes(row.shuffleReadBytes)],
    ["Spilled", row.spillBytes ? bytes(row.spillBytes) : "none"],
    ["Tasks", row.failedTasks ? `${count(row.tasks)} (${row.failedTasks} failed)` : count(row.tasks)],
    ["CPU time", ms(row.cpuTimeMs)],
    ["Compute cost", row.costUsd > 0 ? usd(row.costUsd) : "–"],
    ["Engine", row.engineName || engineLabel(row.appId)],
  ];
  const profile = `/queries/${statementPath(row)}`;
  return (
    <aside aria-label="Selected statement" className="w-[480px] shrink-0 border-l border-steel-2 bg-steel-0 overflow-y-auto shadow-xl">
      <div className="px-5 pt-4 pb-3 border-b border-steel-2 flex items-start gap-3 sticky top-0 bg-steel-0/95 backdrop-blur-sm z-10">
        <div className="min-w-0 flex-1">
          <div className="flex items-center gap-2 text-[13px]">
            <StateDot state={row.state} />
            <span className={row.state === "FAILED" ? "text-fail font-semibold" : row.state === "RUNNING" ? "text-run font-semibold" : "text-ink font-semibold"}>
              {STATE_LABEL[row.state]}
            </span>
            <span className="text-mist">· {row.user ?? row.sparkUser}</span>
          </div>
          <div className="text-mist text-[12px] mt-0.5 truncate code" title={row.statementId ?? row.key}>
            {row.statementId ?? row.key}
          </div>
        </div>
        <button onClick={onClose} className="text-mist hover:text-ink px-1.5 py-0.5 rounded hover:bg-steel-1" aria-label="Close">
          ✕
        </button>
      </div>

      {/* Quick anomaly badges */}
      {(row.spillBytes > 0 || row.failedTasks > 0 || (row.durationMs ?? 0) >= 30_000) && (
        <div className="px-5 pt-3 flex flex-wrap gap-1.5 text-[11px] font-semibold">
          {row.spillBytes > 0 && (
            <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-heat)] border border-[var(--color-line-heat)] text-[var(--color-heat-3)]">
              Spilled {bytes(row.spillBytes)}
            </span>
          )}
          {row.failedTasks > 0 && (
            <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-fail)] border border-[var(--color-line-fail)] text-[var(--color-ink-fail)]">
              {count(row.failedTasks)} failed tasks
            </span>
          )}
          {(row.durationMs ?? 0) >= 30_000 && (
            <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-mark)] text-[var(--color-ink-mark)]">
              Slow query ({ms(row.durationMs!)})
            </span>
          )}
        </div>
      )}

      <div className="px-5 pt-3.5 flex flex-wrap gap-2">
        <button
          onClick={() => navigate(profile)}
          className="px-3.5 py-1.5 rounded-lg bg-ink text-steel-0 text-[12.5px] font-medium hover:opacity-90 transition-opacity"
        >
          Open Query Profile & DAG →
        </button>
        <button
          onClick={() => navigate(`/history/${appBase(row.appId, row.attemptId)}/SQL/`)}
          className="px-3 py-1.5 rounded-lg border border-steel-2 bg-steel-1 hover:border-steel-3 text-[12.5px] text-ink"
        >
          Open Engine SQL
        </button>
      </div>

      {row.error && <ErrorBox message={row.error} className="mx-5 mt-3.5" />}

      <div className="px-5 pt-4">
        <div className="flex items-center justify-between mb-1.5">
          <span className="text-[11px] font-semibold uppercase tracking-wider text-mist">SQL Statement</span>
          <CopyButton text={sql} label="Copy SQL" copiedLabel="Copied SQL" />
        </div>
        <pre className="text-[12px] leading-[1.6] bg-steel-1 border border-steel-2 rounded-lg p-3 whitespace-pre-wrap break-words max-h-[300px] overflow-auto">
          <SqlHighlight sql={sql} />
        </pre>
      </div>

      <dl className="grid grid-cols-2 gap-2.5 px-5 py-4">
        {stats.map(([k, v]) => (
          <div key={k} className="rounded-lg bg-steel-1/75 border border-steel-2/75 px-3 py-2">
            <dt className="text-[11px] text-mist">{k}</dt>
            <dd className="num text-[13.5px] font-semibold truncate" title={v}>
              {v}
            </dd>
          </div>
        ))}
      </dl>

      {(row.tablesRead.length > 0 || row.tablesWritten.length > 0) && (
        <div className="px-5 pb-4 text-[13px]">
          <div className="text-[11px] font-semibold uppercase tracking-wider text-mist mb-1.5">Tables touched</div>
          <div className="flex flex-wrap gap-1.5">
            {row.tablesRead.map((t) => (
              <span key={t} title={t} className="code text-[11.5px] px-2 py-0.5 rounded-md border border-steel-2 bg-steel-1">
                {tableName(t)}
              </span>
            ))}
            {row.tablesWritten.map((t) => (
              <span key={t} className="code text-[11.5px] px-2 py-0.5 rounded-md border border-[var(--color-line-heat)] bg-[var(--color-tint-heat)]" title="written">
                {tableName(t)} (write)
              </span>
            ))}
          </div>
        </div>
      )}

      <div className="px-5 pb-6 pt-3 border-t border-steel-2 flex flex-wrap gap-2 text-[12px]">
        <button
          type="button"
          onClick={() => onFilterEngine(row.appId)}
          className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-1 text-mist hover:text-ink"
        >
          Filter to this engine
        </button>
        {row.fingerprint && (
          <button
            type="button"
            onClick={() => onFilterFp(row.fingerprint)}
            className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-1 text-mist hover:text-ink"
          >
            All runs of this query
          </button>
        )}
      </div>
    </aside>
  );
}

// ------------------------------------------------------------- page

const DURATIONS: [string, number][] = [
  ["Any duration", 0],
  ["> 10s", 10_000],
  ["> 1 min", 60_000],
  ["> 5 min", 300_000],
];

function initWindow(p0: URLSearchParams): TimeWindow {
  const f = Number(p0.get("from"));
  const t = Number(p0.get("to"));
  if (Number.isFinite(f) && Number.isFinite(t) && f > 0 && t > f) {
    const c = clampWindow(f, t);
    return { from: c.from, to: c.to, presetMs: null };
  }
  const preset = Number(p0.get("win"));
  if (Number.isFinite(preset) && preset >= 60_000 && preset <= MAX_WINDOW_MS) {
    return makePresetWindow(preset);
  }
  // Default to Last 6 hours (rolling, snappy, strictly <= 24h)
  return makePresetWindow(6 * 60 * 60_000);
}

export function QueryHistoryPage({ search }: { search: string }) {
  const p0 = new URLSearchParams(search);
  const [windowState, setWindowState] = useState<TimeWindow>(() => initWindow(p0));
  const [q, setQ] = useState(p0.get("q") ?? "");
  const [typed, setTyped] = useState(p0.get("q") ?? "");
  const [user, setUser] = useState(p0.get("user") ?? "");
  const [app, setApp] = useState(p0.get("app") ?? "");
  const [state, setState] = useState(p0.get("state") ?? "");
  const [minDur, setMinDur] = useState(Number(p0.get("min") ?? 0));
  const [sort, setSort] = useState(p0.get("sort") ?? "start");
  const [fp, setFp] = useState(p0.get("fp") ?? "");
  const [liveTail, setLiveTail] = useState(() => initWindow(p0).presetMs != null);
  const [tick, setTick] = useState(0);
  const [lastUpdated, setLastUpdated] = useState<number | null>(null);
  const [res, setRes] = useState<QuerySearch | null>(null);
  const [err, setErr] = useState<Error | null>(null);
  const [sel, setSel] = useState<QueryRow | null>(null);

  // Effective [from, to) — strictly <= 24h; if rolling preset, slides forward on every tick
  const { from, to } = useMemo(() => {
    if (windowState.presetMs != null) {
      const now = Date.now();
      return { from: now - windowState.presetMs, to: now };
    }
    const c = clampWindow(windowState.from, windowState.to);
    return { from: c.from, to: c.to };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [windowState, tick]);

  // debounce typing
  useEffect(() => {
    const t = setTimeout(() => setQ(typed), 220);
    return () => clearTimeout(t);
  }, [typed]);

  // Live auto-refresh every 5s when anchored to a rolling window (pauses when tab is hidden)
  useEffect(() => {
    if (!liveTail || windowState.presetMs == null) return;
    const id = setInterval(() => {
      if (typeof document === "undefined" || !document.hidden) setTick((n) => n + 1);
    }, 5000);
    const onVis = () => {
      if (typeof document !== "undefined" && !document.hidden) setTick((n) => n + 1);
    };
    if (typeof document !== "undefined") document.addEventListener("visibilitychange", onVis);
    return () => {
      clearInterval(id);
      if (typeof document !== "undefined") document.removeEventListener("visibilitychange", onVis);
    };
  }, [liveTail, windowState.presetMs]);

  // Fetch statement stream + histogram in one request
  useEffect(() => {
    let live = true;
    searchQueries({ from, to, q, user, app, state, minDurationMs: minDur, sort, fp })
      .then((r) => {
        if (!live) return;
        setRes(r);
        setErr(null);
        setLastUpdated(Date.now());
      })
      .catch((e) => live && setErr(e instanceof Error ? e : new Error(String(e))));
    const u = new URLSearchParams({
      ...(windowState.presetMs != null ? { win: String(windowState.presetMs) } : { from: String(Math.round(from)), to: String(Math.round(to)) }),
      ...(q && { q }),
      ...(user && { user }),
      ...(app && { app }),
      ...(state && { state }),
      ...(minDur && { min: String(minDur) }),
      ...(sort !== "start" && { sort }),
      ...(fp && { fp }),
    });
    history.replaceState(null, "", `/?${u}`);
    return () => {
      live = false;
    };
  }, [from, to, q, user, app, state, minDur, sort, fp, windowState.presetMs]);

  // keyboard: / to search, j/k to move, Enter to open profile, Esc to close
  const inputRef = useRef<HTMLInputElement>(null);
  useEffect(() => {
    const on = (e: KeyboardEvent) => {
      if (e.target instanceof HTMLInputElement || e.target instanceof HTMLSelectElement) {
        if (e.key === "Escape") (e.target as HTMLElement).blur();
        return;
      }
      if (e.key === "/") {
        e.preventDefault();
        inputRef.current?.focus();
      } else if (e.key === "Escape") {
        setSel(null);
      } else if (e.key === "Enter" && sel) {
        navigate(`/queries/${statementPath(sel)}`);
      } else if ((e.key === "j" || e.key === "k") && res?.hits.length) {
        e.preventDefault();
        const i = sel ? res.hits.findIndex((h) => h.key === sel.key && h.appId === sel.appId) : -1;
        const n = e.key === "j" ? Math.min(res.hits.length - 1, i + 1) : Math.max(0, i - 1);
        setSel(res.hits[n]);
        requestAnimationFrame(() => {
          document.querySelector('[data-selected-query="true"]')?.scrollIntoView({ block: "nearest" });
        });
      }
    };
    window.addEventListener("keydown", on);
    return () => window.removeEventListener("keydown", on);
  }, [res, sel]);

  const maxDur = Math.max(1, ...(res?.hits ?? []).map((h) => h.durationMs ?? 0));

  const stateCounts = useMemo(() => {
    const m = new Map<string, number>(res?.facets.states ?? []);
    return {
      running: m.get("RUNNING") ?? 0,
      failed: m.get("FAILED") ?? 0,
      finished: m.get("FINISHED") ?? 0,
    };
  }, [res]);

  const telemetry = useMemo(() => {
    const hits = res?.hits ?? [];
    const durs = hits
      .map((h) => h.durationMs)
      .filter((d): d is number => d != null && d >= 0)
      .sort((a, b) => a - b);
    const p50 = durs.length ? durs[Math.floor(durs.length * 0.5)] : null;
    const p95 = durs.length ? durs[Math.min(durs.length - 1, Math.floor(durs.length * 0.95))] : null;
    let totalRead = 0;
    let totalSpill = 0;
    for (const h of hits) {
      totalRead += h.inputBytes ?? 0;
      totalSpill += h.spillBytes ?? 0;
    }
    const mins = Math.max(1, (to - from) / 60_000);
    const qpm = res ? res.inRange / mins : 0;
    return { p50, p95, totalRead, totalSpill, qpm };
  }, [res, from, to]);

  return (
    <div className="flex h-[calc(100vh-54px)]">
      <div className="flex-1 min-w-0 flex flex-col">
        <div className="px-6 pt-4 pb-3 border-b border-steel-2 bg-steel-0">
          <div className="flex flex-wrap items-center justify-between gap-3 mb-3">
            <div className="flex flex-wrap items-center gap-3">
              <h1 className="text-[21px] font-semibold tracking-tight">Live Query Stream</h1>
              <TimeWindowPicker
                value={{ from, to, presetMs: windowState.presetMs }}
                onChange={(next) => {
                  setWindowState(next);
                  setLiveTail(next.presetMs != null);
                }}
              />
            </div>

            <div className="flex items-center gap-2 text-[12px]">
              {windowState.presetMs != null && (
                <button
                  type="button"
                  onClick={() => setLiveTail((v) => !v)}
                  className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full border font-medium transition-colors ${
                    liveTail
                      ? "border-emerald-500/40 bg-emerald-500/12 text-emerald-700 dark:text-emerald-300"
                      : "border-steel-2 bg-steel-1 text-mist hover:text-ink"
                  }`}
                  title="Auto-refresh every 5 seconds"
                >
                  <span className={`w-1.5 h-1.5 rounded-full ${liveTail ? "bg-emerald-500 animate-pulse" : "bg-mist"}`} />
                  {liveTail ? "Live · 5s" : "Paused"}
                </button>
              )}
              {res && res.hits.length > 0 && (
                <button
                  type="button"
                  onClick={() => {
                    const esc = (v: unknown) => `"${String(v ?? "").replace(/"/g, '""')}"`;
                    const header = ["submitted_iso", "state", "app_id", "user", "duration_ms", "input_bytes", "shuffle_read_bytes", "spill_bytes", "tasks", "failed_tasks", "cost_usd", "sql"];
                    const lines = [
                      header.join(","),
                      ...res.hits.map((h) =>
                        [
                          new Date(h.submitted).toISOString(),
                          h.state,
                          h.appId,
                          h.user ?? h.sparkUser,
                          h.durationMs ?? "",
                          h.inputBytes,
                          h.shuffleReadBytes,
                          h.spillBytes,
                          h.tasks,
                          h.failedTasks,
                          h.costUsd,
                          (h.sqlHead ?? '').replace(/\s+/g, " ").slice(0, 500),
                        ]
                          .map(esc)
                          .join(","),
                      ),
                    ];
                    const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" });
                    const url = URL.createObjectURL(blob);
                    const a = document.createElement("a");
                    a.href = url;
                    a.download = `ember-queries-${new Date(from).toISOString().slice(0, 16).replace(/[:T]/g, "-")}.csv`;
                    document.body.appendChild(a);
                    a.click();
                    a.remove();
                    URL.revokeObjectURL(url);
                  }}
                  className="px-2.5 py-1 rounded-lg border border-steel-2 bg-steel-1 text-mist hover:text-ink"
                  title="Export visible queries in this 24h slot as CSV"
                >
                  CSV ↓
                </button>
              )}
              <button
                type="button"
                onClick={() => {
                  clearApiCache();
                  setTick((n) => n + 1);
                }}
                className="px-2.5 py-1 rounded-lg border border-steel-2 bg-steel-1 text-mist hover:text-ink"
                title="Force refresh now"
              >
                ↻
              </button>
              {lastUpdated && <span className="text-[11.5px] text-mist num hidden sm:inline">{clock(lastUpdated)}</span>}
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-2">
            {/* SQL search */}
            <div className="relative flex-1 min-w-[260px]">
              <input
                ref={inputRef}
                value={typed}
                onChange={(e) => setTyped(e.target.value)}
                placeholder="Search SQL text, table, or keyword…"
                aria-label="Search SQL text"
                className="w-full h-8 pl-3 pr-10 rounded-lg border border-steel-3 bg-steel-0 code text-[12.5px] placeholder:font-sans placeholder:text-mist/80 focus:border-cool focus:outline-none"
              />
              <kbd className="absolute right-2 top-1/2 -translate-y-1/2 text-[10.5px] text-mist border border-steel-2 rounded px-1.5 py-0.5 bg-steel-1">/</kbd>
            </div>

            {/* Engine filter */}
            <select
              aria-label="Engine"
              value={app}
              onChange={(e) => setApp(e.target.value)}
              className={`h-8 rounded-lg border px-2.5 text-[12.5px] max-w-[210px] ${
                app ? "border-cool bg-[var(--color-tint-cool)] text-ink font-medium" : "border-steel-3 bg-steel-0"
              }`}
            >
              <option value="">All engines</option>
              {app && !(res?.facets.engines ?? []).some(([e]) => e === app) && <option value={app}>{engineLabel(app)}</option>}
              {(res?.facets.engines ?? []).map(([e, n]) => (
                <option key={e} value={e}>
                  {engineLabel(e)} ({n})
                </option>
              ))}
            </select>

            <select aria-label="User" value={user} onChange={(e) => setUser(e.target.value)} className="h-8 rounded-lg border border-steel-3 bg-steel-0 px-2.5 text-[12.5px]">
              <option value="">All users</option>
              {(res?.facets.users ?? []).map(([u, n]) => (
                <option key={u} value={u}>
                  {u} ({n})
                </option>
              ))}
            </select>

            <select aria-label="Duration" value={minDur} onChange={(e) => setMinDur(Number(e.target.value))} className="h-8 rounded-lg border border-steel-3 bg-steel-0 px-2.5 text-[12.5px]">
              {DURATIONS.map(([l, v]) => (
                <option key={v} value={v}>
                  {l}
                </option>
              ))}
            </select>

            {fp && (
              <span className="h-8 inline-flex items-center gap-1.5 pl-2.5 pr-1.5 rounded-lg bg-[var(--color-tint-cool)] text-cool text-[12px] font-medium">
                Same query template
                <button className="text-cool/70 hover:text-cool px-1" aria-label="Show all queries" onClick={() => setFp("")}>
                  ✕
                </button>
              </span>
            )}
          </div>

          <div className="mt-2.5">
            <WindowHistogram
              from={from}
              to={to}
              hist={res?.histogram ?? null}
              onZoom={(a, b) => {
                const c = clampWindow(a, b);
                setWindowState({ from: c.from, to: c.to, presetMs: null });
                setLiveTail(false);
              }}
            />
          </div>
        </div>

        {/* Status quick-filter & live telemetry ribbon */}
        <div className="px-6 py-2 flex flex-wrap items-center gap-3 text-[12px] border-b border-steel-2 bg-steel-1">
          <div className="flex items-center gap-1.5">
            <button
              type="button"
              onClick={() => setState("")}
              className={`px-2.5 py-0.5 rounded-full border transition-colors ${
                state === "" ? "border-ink bg-steel-2 text-ink font-medium" : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              All{res ? ` (${count(res.inRange)})` : ""}
            </button>
            <button
              type="button"
              onClick={() => setState(state === "RUNNING" ? "" : "RUNNING")}
              className={`inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border transition-colors ${
                state === "RUNNING"
                  ? "border-run bg-[var(--color-tint-cool)] text-run font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              <span className={`w-1.5 h-1.5 rounded-full bg-run ${stateCounts.running > 0 ? "animate-pulse" : ""}`} />
              Running ({count(stateCounts.running)})
            </button>
            <button
              type="button"
              onClick={() => setState(state === "FAILED" ? "" : "FAILED")}
              className={`px-2.5 py-0.5 rounded-full border transition-colors ${
                state === "FAILED"
                  ? "border-fail bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              Failed ({count(stateCounts.failed)})
            </button>
            <button
              type="button"
              onClick={() => setMinDur(minDur === 10_000 ? 0 : 10_000)}
              className={`px-2.5 py-0.5 rounded-full border transition-colors ${
                minDur >= 10_000
                  ? "border-[var(--color-heat-2)] bg-[var(--color-tint-heat)] text-[var(--color-heat-3)] font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              Slow &gt;10s
            </button>
          </div>

          <div className="flex flex-wrap items-center gap-3 num text-mist">
            {res ? (
              <>
                <span>
                  <strong className="text-ink font-medium">{count(res.matched)}</strong> shown ({res.elapsedMs < 1 ? "<1" : Math.round(res.elapsedMs)} ms)
                </span>
                {telemetry.qpm >= 0.1 && <span className="hidden lg:inline">{telemetry.qpm.toFixed(1)} q/min</span>}
                {telemetry.p50 != null && (
                  <span className="hidden xl:inline">
                    p50 <strong className="text-ink font-medium">{ms(telemetry.p50)}</strong> · p95 <strong className="text-ink font-medium">{ms(telemetry.p95!)}</strong>
                  </span>
                )}
                {telemetry.totalRead > 0 && <span className="hidden 2xl:inline">Read {bytes(telemetry.totalRead)}</span>}
                {telemetry.totalSpill > 0 && <span className="text-[var(--color-heat-3)] font-medium">Spill {bytes(telemetry.totalSpill)}</span>}
                {res.sample && <span className="px-1.5 py-0.5 rounded bg-[var(--color-tint-mark)] text-[var(--color-ink-mark)] text-[11px]">Sample</span>}
              </>
            ) : (
              <span>Searching…</span>
            )}
          </div>

          <label className="ml-auto flex items-center gap-1.5 text-mist">
            Sort
            <select value={sort} onChange={(e) => setSort(e.target.value)} className="bg-steel-0 border border-steel-2 rounded-md px-2 py-0.5 text-ink">
              <option value="start">Newest first</option>
              <option value="oldest">Oldest first</option>
              <option value="duration">Longest</option>
              <option value="input">Most data read</option>
              <option value="cpu">Most CPU</option>
              <option value="cost">Highest cost</option>
            </select>
          </label>
        </div>

        {err instanceof SearchUnavailable ? (
          <div className="px-6 py-12 max-w-xl">
            <h2 className="text-[16px] font-medium mb-1">Query history isn't available</h2>
            <p className="text-mist">
              {err.message} Statement search needs indexing turned on (<span className="code text-[12.5px]">ember.index.enabled=true</span>, the default).
            </p>
          </div>
        ) : (
          err && <div className="px-6 py-3 text-fail">{err.message}</div>
        )}

        <div className="flex-1 overflow-auto">
          <table className="w-full text-[13px] border-collapse">
            <thead className="sticky top-0 bg-steel-0 z-10">
              <tr className="text-mist text-[11px] uppercase tracking-wider text-left border-b border-steel-2">
                <th className="w-10 pl-6 py-2 font-medium" aria-label="Status" />
                <th className="py-2 pr-5 font-medium">SQL Statement</th>
                <th className="py-2 pr-4 font-medium">User</th>
                <th className="py-2 pr-4 font-medium">Submitted</th>
                <th className="py-2 pr-4 font-medium text-right">Duration</th>
                <th className="py-2 pr-4 font-medium text-right">Read / Spill</th>
                <th className="py-2 pr-6 font-medium">Engine</th>
              </tr>
            </thead>
            <tbody>
              {res?.hits.map((h) => {
                const active = sel?.key === h.key && sel.appId === h.appId;
                return (
                  <tr
                    key={h.appId + h.key}
                    onClick={() => setSel(active ? null : h)}
                    onDoubleClick={() => navigate(`/queries/${statementPath(h)}`)}
                    aria-selected={active}
                    data-selected-query={active ? "true" : undefined}
                    className={`group border-b border-steel-2 cursor-pointer align-top transition-colors ${
                      active ? "bg-[var(--color-tint-cool)]" : "hover:bg-steel-1"
                    }`}
                  >
                    <td className="pl-6 pr-2 pt-[14px]">
                      <StateDot state={h.state} />
                    </td>
                    <td className="py-2.5 pr-5 max-w-[660px] text-[12.5px] leading-[1.5] text-ink">
                      <SqlLines sql={h.sqlHead} snippet={h.snippet} />
                      {h.error && <div className="text-fail text-[11.5px] mt-1 truncate">{errorParts(h.error).summary}</div>}
                    </td>
                    <td className="py-2.5 pr-4 whitespace-nowrap text-[12.5px]">{h.user ?? <span className="text-mist">{h.sparkUser}</span>}</td>
                    <td className="py-2.5 pr-4 whitespace-nowrap num text-mist text-[12.5px]">{clock(h.submitted)}</td>
                    <td className="py-2.5 pr-4 text-right num whitespace-nowrap">
                      {h.durationMs != null ? (
                        <span className="inline-flex items-center gap-2 justify-end">
                          <span className="h-1.5 rounded-full" style={{ width: 4 + 44 * Math.sqrt(h.durationMs / maxDur), background: durationColor(h.durationMs, maxDur) }} />
                          <span className="font-medium">{ms(h.durationMs)}</span>
                        </span>
                      ) : (
                        <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full bg-[var(--color-tint-cool)] text-run text-[11.5px] font-semibold">
                          <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />
                          running
                        </span>
                      )}
                    </td>
                    <td className="py-2.5 pr-4 text-right num whitespace-nowrap text-[12.5px]">
                      <div className="text-ink">{bytes(h.inputBytes)}</div>
                      {h.spillBytes > 0 && <div className="text-[11px] text-[var(--color-heat-3)] font-medium">{bytes(h.spillBytes)} spill</div>}
                    </td>
                    <td className="py-2.5 pr-6 whitespace-nowrap" onClick={(e) => e.stopPropagation()}>
                      <div className="inline-flex items-center gap-1.5">
                        <button
                          type="button"
                          onClick={() => setApp(app === h.appId ? "" : h.appId)}
                          title={`Filter to engine ${h.appId}`}
                          className={`code text-[11.5px] px-2 py-0.5 rounded-md border transition-colors ${
                            app === h.appId
                              ? "border-cool bg-[var(--color-tint-cool)] text-cool font-medium"
                              : "border-steel-2 bg-steel-1 text-mist hover:text-ink"
                          }`}
                        >
                          {engineLabel(h.appId)}
                        </button>
                        <button
                          type="button"
                          onClick={() => navigate(`/queries/${statementPath(h)}`)}
                          className="opacity-0 group-hover:opacity-100 px-1.5 py-0.5 rounded bg-ink text-steel-0 text-[11px] font-medium transition-opacity"
                          title="Open full Query Profile & DAG"
                        >
                          DAG →
                        </button>
                      </div>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {res && res.hits.length === 0 && (
            <div className="px-6 py-16 max-w-xl">
              <h2 className="text-[16px] font-medium mb-1">No statements in this time slot</h2>
              <p className="text-mist text-[13.5px]">
                Nothing between {clock(from)} and {clock(to)} matches these filters. Use ‹ / › to step across 24h slots or clear a filter.
              </p>
            </div>
          )}
          {res && res.matched > res.hits.length && (
            <p className="px-6 py-4 text-mist text-[12.5px]">Showing the first {res.hits.length} of {count(res.matched)}. Narrow the time slot or add SQL keywords to see the rest.</p>
          )}
        </div>
      </div>
      {sel && (
        <Detail
          row={sel}
          onClose={() => setSel(null)}
          onFilterEngine={(id) => {
            setApp(id);
            setSel(null);
          }}
          onFilterFp={(f) => {
            setFp(f);
            setSel(null);
          }}
        />
      )}
    </div>
  );
}
