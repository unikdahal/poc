import { SearchInput } from "../components/SearchInput";
import { useEffect, useMemo, useRef, useState } from "react";
import { getStatement, SearchUnavailable, searchQueries, statementPath, type QueryDetail, type QueryRow, type QuerySearch } from "../queries";
import { bytes, count, errorParts, ms, tableName, usd } from "../format";
import { navigate } from "../router";
import { appBase } from "../api";
import { Icon } from "../components/Icon";
import { CopyButton, Link } from "../components/ui";
import { SqlHighlight } from "../components/SqlHighlight";
import { clampWindow, makePresetWindow, MAX_WINDOW_MS, TimeWindowPicker, type TimeWindow } from "../components/TimeWindowPicker";

const timeFormat = (seconds: boolean) => new Intl.DateTimeFormat(undefined, {
  hour: "2-digit", minute: "2-digit", second: seconds ? "2-digit" : undefined, hourCycle: "h23",
});
const hhmm = timeFormat(false).format;
const clock = timeFormat(true).format;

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
            <span>Drag to zoom</span>
          )}
        </span>
        <span className="flex items-center gap-3">
          <span className="inline-flex items-center gap-1">
            <span className="w-2 h-2 rounded-[2px] bg-cool/75" /> Other
          </span>
          <span className="inline-flex items-center gap-1">
            <span className="w-2 h-2 rounded-[2px] bg-fail" /> Failed
          </span>
        </span>
      </div>
      <svg
        ref={ref}
        viewBox={`0 0 ${W} ${H + 1}`}
        preserveAspectRatio="none"
        className="w-full h-[55px] cursor-crosshair touch-pan-y"
        role="img"
        aria-label="Statements per time bucket; drag to zoom into a narrower slot"
        onPointerDown={(e) => {
          e.currentTarget.setPointerCapture(e.pointerId);
          const t = tAt(e.clientX);
          setDrag([t, t]);
        }}
        onPointerMove={(e) => {
          const t = tAt(e.clientX);
          if (drag) setDrag([drag[0], t]);
          const idx = Math.min(bins - 1, Math.max(0, Math.floor((t - from) / binMs)));
          setHoverIdx(ok.length > 0 ? idx : null);
        }}
        onPointerUp={() => {
          if (drag) {
            const a = Math.min(...drag);
            const b = Math.max(...drag);
            if (b - a >= 60_000) onZoom(a, b);
          }
          setDrag(null);
        }}
        onPointerCancel={() => setDrag(null)}
        onPointerLeave={() => {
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
      </svg>
      <div className="flex justify-between text-mist text-[10.5px] mt-0.5">
        {ticks.map((f) => <span key={f}>{hhmm(from + f * span)}</span>)}
      </div>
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
  const [loadError, setLoadError] = useState(false);
  const [full, setFull] = useState<QueryDetail | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      getStatement(row, false, controller.signal).then(setFull, () => {
        if (!controller.signal.aborted) setLoadError(true);
      });
    }, 160);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [row.appId, row.attemptId, row.key]);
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
    <aside aria-label="Selected statement" className="statement-panel">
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
          {full && <CopyButton text={sql} label="Copy SQL" copiedLabel="Copied SQL" />}
        </div>
        <pre className="text-[12px] leading-[1.6] bg-steel-1 border border-steel-2 rounded-lg p-3 whitespace-pre-wrap break-words max-h-[300px] overflow-auto">
          <SqlHighlight sql={sql} />
          {!full && <span className="block text-mist">{loadError ? "Full SQL unavailable. Showing preview." : "Loading full SQL…"}</span>}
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

const identity = (row: QueryRow) => statementPath(row);

function ResultGrid({ rows, selected, onSelect, compact, onEngine }: {
  rows: QueryRow[];
  selected: QueryRow | null;
  onSelect: (row: QueryRow | null) => void;
  compact: boolean;
  onEngine: (id: string) => void;
}) {
  const viewport = useRef<HTMLDivElement>(null);
  const [bounds, setBounds] = useState({ top: 0, height: 640 });
  const height = compact ? 36 : 54;
  const max = useMemo(() => rows.reduce((m, r) => Math.max(m, r.durationMs ?? 0), 1), [rows]);
  const selectedId = selected && identity(selected);
  useEffect(() => {
    const el = viewport.current!;
    const measure = () => setBounds({ top: el.scrollTop, height: el.clientHeight });
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);
  const index = selectedId ? rows.findIndex((r) => identity(r) === selectedId) : -1;
  useEffect(() => {
    const el = viewport.current!;
    if (index < 0) return;
    const top = index * height;
    if (top < el.scrollTop) el.scrollTop = top;
    else if (top + height > el.scrollTop + el.clientHeight - 36) el.scrollTop = top + height - el.clientHeight + 36;
  }, [index, height]);

  const start = Math.min(rows.length, Math.max(0, Math.floor(bounds.top / height) - 5));
  const end = Math.min(rows.length, start + Math.ceil(bounds.height / height) + 11);
  return (
    <div ref={viewport} className="result-scroll" onScroll={(e) => {
      const top = e.currentTarget.scrollTop;
      if (Math.abs(bounds.top - top) >= height) setBounds({ ...bounds, top });
    }}>
      <table className="result-table" aria-label="Queries" aria-rowcount={rows.length + 1}>
        <thead><tr>
          <th style={{ width: 123 }}>Status</th><th>Statement</th><th style={{ width: "12%" }}>User</th>
          <th style={{ width: 102 }}>Submitted</th><th className="right" style={{ width: 126 }}>Duration</th>
          <th className="right" style={{ width: 105 }}>Read</th><th style={{ width: 130 }}>Engine</th>
          <th style={{ width: 44 }} aria-label="Profile" />
        </tr></thead>
        <tbody>
          {start > 0 && <tr aria-hidden><td colSpan={8} style={{ height: start * height }} /></tr>}
          {rows.slice(start, end).map((row, i) => {
            const id = identity(row);
            const active = selectedId === id;
            const duration = row.durationMs;
            const user = row.user ?? row.sparkUser;
            return (
              <tr key={id} aria-rowindex={start + i + 2} aria-selected={active} style={{ height }}
                onClick={() => onSelect(active ? null : row)} onDoubleClick={() => navigate(`/queries/${id}`)}>
                <td><span className="result-badge" data-state={row.state}>
                  <Icon name={row.state === "FINISHED" ? "check" : row.state === "RUNNING" ? "running" : "failed"} size={13} />
                  {STATE_LABEL[row.state] ?? row.state}
                </span></td>
                <td><button className="sql-preview" title="Inspect statement" aria-expanded={active}>
                  <SqlLines sql={row.sqlHead} snippet={row.snippet} />
                  {!compact && row.error && <span className="block truncate text-fail text-xs">{errorParts(row.error).summary}</span>}
                </button></td>
                <td title={user}>{user}</td>
                <td className="text-mist" title={new Date(row.submitted).toLocaleString()}>{clock(row.submitted)}</td>
                <td className="right">{duration == null ? "—" : <span className="duration-cell">
                  <i style={{ width: 3 + 34 * Math.sqrt(Math.max(0, duration) / max), background: durationColor(duration, max) }} />{ms(duration)}
                </span>}</td>
                <td className="right">{bytes(row.inputBytes)}{!compact && row.spillBytes > 0 && <small>{bytes(row.spillBytes)} spill</small>}</td>
                <td><button className="engine-filter" title={`Filter to ${row.appId}`} onClick={(e) => {
                  e.stopPropagation();
                  onEngine(row.appId);
                }}>{engineLabel(row.appId)}</button></td>
                <td onClick={(e) => e.stopPropagation()}><Link className="icon-button" to={`/queries/${id}`} title="Open query profile and DAG"><Icon name="arrow" /></Link></td>
              </tr>
            );
          })}
          {end < rows.length && <tr aria-hidden><td colSpan={8} style={{ height: (rows.length - end) * height }} /></tr>}
        </tbody>
      </table>
    </div>
  );
}

function exportRows(rows: QueryRow[], from: number) {
  const fields = ["submitted_iso", "state", "app_id", "user", "duration_ms", "input_bytes", "shuffle_read_bytes", "spill_bytes", "tasks", "failed_tasks", "cost_usd", "sql_preview"];
  const quote = (v: unknown) => {
    const text = String(v ?? "");
    const safe = typeof v === "string" && /^\s*[=+@-]/.test(text) ? "'" + text : text;
    return '"' + safe.replace(/"/g, '""') + '"';
  };
  const lines = rows.map((r) => [
    new Date(r.submitted).toISOString(), r.state, r.appId, r.user ?? r.sparkUser, r.durationMs, r.inputBytes,
    r.shuffleReadBytes, r.spillBytes, r.tasks, r.failedTasks, r.costUsd, r.sqlHead,
  ].map(quote).join(","));
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([[fields.join(","), ...lines].join("\n")], { type: "text/csv;charset=utf-8" }));
  a.download = `ember-queries-${from}.csv`;
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}

export function QueryHistoryPage({ search }: { search: string }) {
  const p0 = new URLSearchParams(search);
  const [windowState, setWindowState] = useState<TimeWindow>(() => initWindow(p0));
  const [q, setQ] = useState(p0.get("q") ?? "");
  const [editing, setEditing] = useState(false);
  const [reset, setReset] = useState(0);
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

  const [compact, setCompact] = useState(false);
  const [limit, setLimit] = useState(200);
  const [busy, setBusy] = useState(false);
  const [showChart, setShowChart] = useState(true);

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

  // Live auto-refresh every 5s when anchored to a rolling window (pauses when tab is hidden)
  useEffect(() => {
    if (!liveTail || busy || editing || windowState.presetMs == null) return;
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
  }, [liveTail, windowState.presetMs, busy, editing]);

  // Coalesce successive filter toggles. Text has already settled in the input.
  const filters = JSON.stringify([user, app, state, minDur, sort, fp, limit, windowState]);
  const lastRequest = useRef({ filters, q });
  // Fetch statement stream + histogram in one request
  useEffect(() => {
    const controller = new AbortController();
    setBusy(true);
    const fetchRows = () => {
      lastRequest.current = { filters, q };
      searchQueries({ from, to, q, user, app, state, minDurationMs: minDur, sort, fp, limit }, controller.signal)
        .then((r) => {
          if (controller.signal.aborted) return;
          setRes(r);
          setSel((old) => old && (r.hits.find((h) => identity(h) === identity(old)) ?? null));
          setErr(null);
          setLastUpdated(Date.now());
        })
        .catch((e) => !controller.signal.aborted && setErr(e instanceof Error ? e : new Error(String(e))))
        .finally(() => { if (!controller.signal.aborted) setBusy(false); });
    };
    const delay = filters !== lastRequest.current.filters && q === lastRequest.current.q;
    const timer = delay ? window.setTimeout(fetchRows, 180) : undefined;
    if (!delay) fetchRows();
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
    history.replaceState(null, "", `${location.pathname}?${u}`);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [filters, from, to, q, user, app, state, minDur, sort, fp, windowState.presetMs, tick, limit]);

  // keyboard: / to search, j/k to move, Enter to open profile, Esc to close
  const inputRef = useRef<HTMLInputElement>(null);
  useEffect(() => {
    const on = (e: KeyboardEvent) => {
      if (e.defaultPrevented || e.ctrlKey || e.metaKey || e.altKey || document.querySelector('[aria-modal="true"]')) return;
      if (e.target instanceof HTMLInputElement || e.target instanceof HTMLSelectElement) {
        if (e.key === "Escape") (e.target as HTMLElement).blur();
        return;
      }
      if (e.key === "/") {
        e.preventDefault();
        inputRef.current?.focus();
      } else if (e.key === "Escape") {
        setSel(null);
      } else if (e.key === "Enter" && sel && !(e.target instanceof HTMLButtonElement || e.target instanceof HTMLAnchorElement)) {
        navigate(`/queries/${statementPath(sel)}`);
      } else if ((e.key === "j" || e.key === "k") && res?.hits.length) {
        e.preventDefault();
        const i = sel ? res.hits.findIndex((h) => identity(h) === identity(sel)) : -1;
        const n = e.key === "j" ? Math.min(res.hits.length - 1, i + 1) : Math.max(0, i - 1);
        setSel(res.hits[n]);
      }
    };
    window.addEventListener("keydown", on);
    return () => window.removeEventListener("keydown", on);
  }, [res, sel]);

  const telemetry = useMemo(() => {
    const hits = res?.hits ?? [];
    const durs = hits
      .map((h) => h.durationMs)
      .filter((d): d is number => d != null && d >= 0)
      .sort((a, b) => a - b);
    const p50 = durs.length ? durs[Math.floor(durs.length * 0.5)] : null;
    const p95 = durs.length ? durs[Math.min(durs.length - 1, Math.floor(durs.length * 0.95))] : null;
    const totalSpill = hits.reduce((sum, h) => sum + h.spillBytes, 0);
    return { p50, p95, totalSpill };
  }, [res]);

  const filtered = Boolean(editing || q || user || app || state || fp || minDur);
  const clear = () => {
    setQ(""); setReset((n) => n + 1); setEditing(false); setUser(""); setApp(""); setState(""); setFp(""); setMinDur(0); setSel(null);
  };
  const tabs = [
    ["", "All queries"], ["RUNNING", "Running"], ["FAILED", "Failed"], ["FINISHED", "Succeeded"],
  ];
  const counts = new Map(res?.facets.states);
  const filterKey = JSON.stringify([q, user, app, state, minDur, sort, fp, windowState]);
  useEffect(() => setSel(null), [filterKey]);

  return (
    <div className="explorer">
      <div className="explorer-title">
        <h1>Query history</h1>
        <div className="flex items-center gap-2">
          {lastUpdated && <span className="last-refresh">Updated {clock(lastUpdated)}</span>}
          {windowState.presetMs != null && (
            <button className="control live" aria-pressed={liveTail} onClick={() => setLiveTail(!liveTail)}
              title={liveTail ? "Pause automatic refresh" : "Resume automatic refresh"}>
              <Icon name={liveTail ? "pause" : "play"} size={14} />{liveTail ? "Live · 5s" : "Paused"}
            </button>
          )}
          <button className="control" title="Refresh queries" aria-label="Refresh queries" disabled={busy} onClick={() => setTick((n) => n + 1)}>
            <Icon name="refresh" size={15} />
          </button>
          <button className="control export" title="Export loaded rows with SQL previews" disabled={!res?.hits.length} onClick={() => res && exportRows(res.hits, from)}>
            <Icon name="download" size={15} />CSV
          </button>
        </div>
      </div>
      <section className="activity card" aria-label="Query activity">
        <div className="activity-bar">
          <button className="flex items-center gap-2 font-semibold" onClick={() => setShowChart(!showChart)} aria-expanded={showChart}>
            <Icon name="activity" />Activity <span className="text-mist text-xs">{showChart ? "−" : "+"}</span>
          </button>
          <TimeWindowPicker value={{ from, to, presetMs: windowState.presetMs }} onChange={(next) => {
            setWindowState(next); setLiveTail(next.presetMs != null);
          }} />
        </div>
        {showChart && <div className="activity-body">
          <div className="activity-metrics">
            <div><span>Matching queries</span><strong>{res ? count(res.matched) : "—"}</strong></div>
            <div><span>Queries / min</span><strong>{res ? (res.matched * 60000 / (res.to - res.from)).toFixed(1) : "—"}</strong></div>
          </div>
          <WindowHistogram from={res?.from ?? from} to={res?.to ?? to} hist={res?.histogram ?? null} onZoom={(a, b) => {
            const c = clampWindow(Math.round(a), Math.round(b));
            setWindowState({ from: c.from, to: c.to, presetMs: null }); setLiveTail(false);
          }} />
        </div>}
      </section>
      <section className="results card" aria-label="Query results" aria-busy={busy}>
        <div className="result-tabs">
          {tabs.map(([key, name]) => (
            <button key={key} aria-pressed={key === state} onClick={() => setState(key)}>
              {key && <StateDot state={key} />}{name}
              {res && <span className="tab-count" title="Before text, user and duration filters">
                {count(key ? counts.get(key) ?? 0 : Array.from(counts.values()).reduce((sum, n) => sum + n, 0))}
              </span>}
            </button>
          ))}
          <button className="icon-button density" aria-pressed={compact} title="Compact rows" aria-label="Compact rows" onClick={() => setCompact(!compact)}><Icon name="density" /></button>
        </div>
        <div className="result-tools">
          <label className="sql-search"><Icon name="search" size={16} />
            <SearchInput key={reset} ref={inputRef} remote value={q} onCommit={setQ} onPendingChange={setEditing} placeholder="Search SQL, table or keyword" aria-label="Search SQL text" />
            <kbd>/</kbd>
          </label>
          <select aria-label="Engine" value={app} onChange={(e) => setApp(e.target.value)}>
            <option value="">All engines</option>
            {app && !res?.facets.engines.some(([id]) => id === app) && <option value={app}>{engineLabel(app)}</option>}
            {res?.facets.engines.map(([id, n]) => <option key={id} value={id}>{engineLabel(id)} ({n})</option>)}
          </select>
          <select aria-label="User" value={user} onChange={(e) => setUser(e.target.value)}>
            <option value="">All users</option>
            {user && !res?.facets.users.some(([id]) => id === user) && <option value={user}>{user}</option>}
            {res?.facets.users.map(([id, n]) => <option key={id} value={id}>{id} ({n})</option>)}
          </select>
          <select aria-label="Duration" value={minDur} onChange={(e) => setMinDur(Number(e.target.value))}>
            {DURATIONS.map(([label, n]) => <option key={n} value={n}>{label}</option>)}
          </select>
          <select aria-label="Sort" value={sort} onChange={(e) => setSort(e.target.value)}>
            <option value="start">Newest first</option><option value="oldest">Oldest first</option>
            <option value="duration">Longest</option><option value="input">Most read</option>
            <option value="spill">Most spill</option><option value="cpu">Most CPU</option><option value="cost">Highest cost</option>
          </select>
          {fp && <button className="control" onClick={() => setFp("")}>Same template ×</button>}
          {filtered && <button className="reset" onClick={clear}>Clear filters</button>}
        </div>
        {err && <div className="px-4 py-3 text-fail" role="alert">
          {err instanceof SearchUnavailable && "Query history unavailable. "}{err.message}
          {res && " Showing the last successful results."}
        </div>}
        {res?.hits.length ? (
          <ResultGrid key={filterKey} rows={res.hits} selected={sel} onSelect={setSel} compact={compact} onEngine={(id) => setApp(app === id ? "" : id)} />
        ) : !err && (
          <div className="empty-queries">
            {busy || !res ? <span role="status">Searching statements…</span> : <>
              <Icon name="search" size={24} /><h2>No matching queries</h2>
              <p>{filtered ? "Try removing a filter or changing the time range." : "Try a previous time window or browse the engines."}</p>
              {filtered ? <button className="control" onClick={clear}>Clear filters</button> : <Link className="control" to="/engines">Browse engines <Icon name="arrow" size={14} /></Link>}
            </>}
          </div>
        )}
        {res && <footer className="result-footer">
          <span>{count(res.hits.length)} of {count(res.matched)} matches · {Math.ceil(res.elapsedMs)} ms {res.sample && "· Sample"}</span>
          <span className="footer-stats" title="Calculated from loaded rows">
            {telemetry.p50 != null && `Loaded rows · p50 ${ms(telemetry.p50)} · p95 ${ms(telemetry.p95!)}`}
            {telemetry.totalSpill > 0 && ` · ${bytes(telemetry.totalSpill)} spill`}
          </span>
          <label>Load <select aria-label="Result limit" value={limit} onChange={(e) => setLimit(Number(e.target.value))}>
            {[200, 500, 1000, 5000].map((n) => <option key={n}>{n}</option>)}
          </select></label>
        </footer>}
      </section>
      {sel && <Detail key={identity(sel)} row={sel} onClose={() => setSel(null)} onFilterEngine={(v) => { setApp(v); setSel(null); }} onFilterFp={(v) => { setFp(v); setSel(null); }} />}
    </div>
  );
}
