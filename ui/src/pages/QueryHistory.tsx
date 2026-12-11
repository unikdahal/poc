import { useEffect, useMemo, useRef, useState } from "react";
import { getStatement, SearchUnavailable, searchQueries, statementPath, type QueryDetail, type QueryRow, type QuerySearch } from "../queries";
import { bytes, count, errorParts, ms, tableName, usd } from "../format";
import { navigate } from "../router";
import { appBase } from "../api";

const DAY = 86_400_000;

function startOfDay(t: number) {
  const d = new Date(t);
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}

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
  return id.replace(/^(spark-|local-)/, "").slice(0, 10);
}

/** The first lines of a statement, or the passage around a search match. */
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
  return <span className="code whitespace-pre-wrap break-words line-clamp-2">{text}</span>;
}

function durationColor(d: number, max: number) {
  const t = Math.min(1, Math.log10(1 + d / 1000) / Math.log10(1 + max / 1000));
  if (t < 0.35) return "var(--color-steel-3)";
  if (t < 0.6) return "#f2b35c";
  if (t < 0.8) return "#e3762d";
  return "#c4421b";
}

// ------------------------------------------------------------- day strip

/** Statements per 15 minutes across the day; drag to narrow the window. */
function DayStrip({ day, hist, from, to, onRange }: { day: number; hist: { ok: number[]; failed: number[] } | null; from: number; to: number; onRange: (a: number, b: number) => void }) {
  const bins = 96;
  const counts = useMemo(() => ({ ok: hist?.ok ?? new Array(bins).fill(0), bad: hist?.failed ?? new Array(bins).fill(0) }), [hist]);
  const max = Math.max(1, ...counts.ok.map((v, i) => v + counts.bad[i]));
  const ref = useRef<SVGSVGElement>(null);
  const [drag, setDrag] = useState<[number, number] | null>(null);
  const W = 1000;
  const H = 54;
  const x = (t: number) => ((t - day) / DAY) * W;
  const tAt = (clientX: number) => {
    const r = ref.current!.getBoundingClientRect();
    const f = Math.min(1, Math.max(0, (clientX - r.left) / r.width));
    return day + Math.round((f * DAY) / 900_000) * 900_000;
  };
  const sel = drag ? [Math.min(...drag), Math.max(...drag)] : [from, to];
  const full = from === day && to === day + DAY;
  return (
    <div className="select-none">
      <svg
        ref={ref}
        viewBox={`0 0 ${W} ${H + 18}`}
        preserveAspectRatio="none"
        className="w-full h-[72px] cursor-crosshair"
        role="img"
        aria-label="Statements per 15 minutes; drag to choose a time window"
        onMouseDown={(e) => {
          const t = tAt(e.clientX);
          setDrag([t, t]);
        }}
        onMouseMove={(e) => drag && setDrag([drag[0], tAt(e.clientX)])}
        onMouseUp={() => {
          if (drag) {
            const a = Math.min(...drag);
            const b = Math.max(...drag);
            if (b - a >= 900_000) onRange(a, b);
            else onRange(day, day + DAY);
          }
          setDrag(null);
        }}
        onMouseLeave={() => setDrag(null)}
      >
        {!full || drag ? <rect x={x(sel[0])} y={0} width={Math.max(2, x(sel[1]) - x(sel[0]))} height={H} fill="var(--color-tint-cool)" /> : null}
        {counts.ok.map((v, i) => {
          const h = ((v + counts.bad[i]) / max) * (H - 4);
          const hb = (counts.bad[i] / max) * (H - 4);
          const t = day + (i * DAY) / bins;
          const inSel = t >= sel[0] && t < sel[1];
          const bx = (i * W) / bins + 1;
          const bw = W / bins - 2;
          return (
            <g key={i} opacity={inSel || full ? 1 : 0.35}>
              <rect x={bx} y={H - h} width={bw} height={h - hb} fill="var(--color-faint)" />
              {hb > 0 && <rect x={bx} y={H - hb} width={bw} height={hb} fill="var(--color-fail)" />}
            </g>
          );
        })}
        <line x1={0} x2={W} y1={H + 0.5} y2={H + 0.5} stroke="var(--color-steel-3)" />
        {Date.now() > day && Date.now() < day + DAY && (
          <g>
            <line x1={x(Date.now())} x2={x(Date.now())} y1={4} y2={H} stroke="var(--color-cool)" strokeDasharray="2 3" />
            <text x={x(Date.now()) + 4} y={12} fontSize={11} fill="var(--color-cool)" fontFamily="inherit">
              now
            </text>
          </g>
        )}
        {[0, 3, 6, 9, 12, 15, 18, 21].map((h) => (
          <text key={h} x={(h / 24) * W + 2} y={H + 14} fontSize={11} fill="var(--color-mist)" fontFamily="inherit" style={{ fontVariantNumeric: "tabular-nums" }}>
            {String(h).padStart(2, "0")}:00
          </text>
        ))}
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

function Detail({ row, onClose }: { row: QueryRow; onClose: () => void }) {
  const [full, setFull] = useState<QueryDetail | null>(null);
  const [copied, setCopied] = useState(false);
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
    ["Duration", row.durationMs != null ? ms(row.durationMs) : "running"],
    ["Read", bytes(row.inputBytes)],
    ["Rows read", count(row.inputRecords)],
    ["Shuffled", bytes(row.shuffleReadBytes)],
    ["Spilled", row.spillBytes ? bytes(row.spillBytes) : "none"],
    ["Tasks", row.failedTasks ? `${count(row.tasks)}, ${row.failedTasks} failed` : count(row.tasks)],
    ["CPU time", ms(row.cpuTimeMs)],
    ["Compute cost", row.costUsd > 0 ? usd(row.costUsd) : "–"],
    ["Source", row.source === "kyuubi-event" ? "Kyuubi events" : row.source === "job-group" ? "Spark job group" : "SQL execution"],
  ];
  const profile = `/queries/${statementPath(row)}`;
  return (
    <aside aria-label="Selected statement" className="w-[460px] shrink-0 border-l border-steel-2 bg-steel-0 overflow-y-auto">
      <div className="px-5 pt-4 pb-3 border-b border-steel-2 flex items-start gap-3">
        <div className="min-w-0 flex-1">
          <div className="flex items-center gap-2 text-[13px]">
            <StateDot state={row.state} />
            <span className={row.state === "FAILED" ? "text-fail font-medium" : "text-ink font-medium"}>{STATE_LABEL[row.state]}</span>
            <span className="text-mist">{row.user ?? row.sparkUser}</span>
          </div>
          <div className="text-mist text-[12.5px] mt-0.5 truncate">Statement {row.statementId ?? row.key}</div>
        </div>
        <button onClick={onClose} className="text-mist hover:text-ink px-1" aria-label="Close">
          ✕
        </button>
      </div>
      {row.error && <ErrorBox message={row.error} className="mx-5 mt-4" />}
      <div className="px-5 pt-4">
        <div className="flex items-center justify-between mb-1.5">
          <span className="text-[12.5px] text-mist">SQL</span>
          <button
            className="text-[12.5px] text-cool hover:underline"
            onClick={() => {
              navigator.clipboard?.writeText(sql);
              setCopied(true);
              setTimeout(() => setCopied(false), 1200);
            }}
          >
            {copied ? "Copied" : "Copy SQL"}
          </button>
        </div>
        <pre className="code text-[12.5px] leading-[1.55] bg-steel-1 border border-steel-2 rounded-md p-3 whitespace-pre-wrap break-words max-h-[300px] overflow-auto">{sql}</pre>
      </div>
      <dl className="grid grid-cols-2 gap-x-6 gap-y-3 px-5 py-4">
        {stats.map(([k, v]) => (
          <div key={k}>
            <dt className="text-[12px] text-mist">{k}</dt>
            <dd className="num text-[14px]">{v}</dd>
          </div>
        ))}
      </dl>
      {(row.tablesRead.length > 0 || row.tablesWritten.length > 0) && (
        <div className="px-5 pb-4 text-[13px]">
          <div className="text-[12px] text-mist mb-1">Tables</div>
          <div className="flex flex-wrap gap-1.5">
            {row.tablesRead.map((t) => (
              <span key={t} title={t} className="code text-[12px] px-1.5 py-0.5 rounded border border-steel-2 bg-steel-1">
                {tableName(t)}
              </span>
            ))}
            {row.tablesWritten.map((t) => (
              <span key={t} className="code text-[12px] px-1.5 py-0.5 rounded border border-[var(--color-line-heat)] bg-[var(--color-tint-heat)]" title="written">
                {tableName(t)} (written)
              </span>
            ))}
          </div>
        </div>
      )}
      <div className="px-5 pb-6 flex gap-2">
        <button onClick={() => navigate(profile)} className="px-3 py-1.5 rounded-md bg-ink text-steel-0 text-[13px] font-medium">
          Open query profile
        </button>
        <button onClick={() => navigate(`/history/${appBase(row.appId, row.attemptId)}/`)} className="px-3 py-1.5 rounded-md border border-steel-3 text-[13px]">
          Open engine
        </button>
      </div>
    </aside>
  );
}

// ------------------------------------------------------------- page

const DURATIONS: [string, number][] = [
  ["Any duration", 0],
  ["Over 10 s", 10_000],
  ["Over 1 min", 60_000],
  ["Over 5 min", 300_000],
];

export function QueryHistoryPage({ search }: { search: string }) {
  const p0 = new URLSearchParams(search);
  const [day, setDay] = useState(() => startOfDay(Number(p0.get("day")) || Date.now()));
  const [win, setWin] = useState<[number, number] | null>(null);
  const [q, setQ] = useState(p0.get("q") ?? "");
  const [typed, setTyped] = useState(p0.get("q") ?? "");
  const [user, setUser] = useState(p0.get("user") ?? "");
  const [state, setState] = useState(p0.get("state") ?? "");
  const [minDur, setMinDur] = useState(Number(p0.get("min") ?? 0));
  const [sort, setSort] = useState(p0.get("sort") ?? "start");
  const [fp, setFp] = useState(p0.get("fp") ?? "");
  const [res, setRes] = useState<QuerySearch | null>(null);
  const [hist, setHist] = useState<{ ok: number[]; failed: number[] } | null>(null);
  const [err, setErr] = useState<Error | null>(null);
  const [sel, setSel] = useState<QueryRow | null>(null);
  const from = win ? win[0] : day;
  const to = win ? win[1] : day + DAY;

  // debounce typing
  useEffect(() => {
    const t = setTimeout(() => setQ(typed), 220);
    return () => clearTimeout(t);
  }, [typed]);

  // The strip shows the whole day with the same filters; with no time window
  // the list query is that same request, so one call serves both.
  useEffect(() => {
    let live = true;
    const filters = { q, user, state, minDurationMs: minDur, sort, fp };
    const list = searchQueries({ from, to, ...filters });
    const strip = win ? searchQueries({ from: day, to: day + DAY, ...filters, limit: 0 }) : list;
    Promise.all([list, strip])
      .then(([r, s]) => {
        if (!live) return;
        setRes(r);
        setHist(s.histogram);
        setErr(null);
      })
      .catch((e) => live && setErr(e instanceof Error ? e : new Error(String(e))));
    const u = new URLSearchParams({ day: String(day), ...(q && { q }), ...(user && { user }), ...(state && { state }), ...(minDur && { min: String(minDur) }), ...(sort !== "start" && { sort }), ...(fp && { fp }) });
    history.replaceState(null, "", `/?${u}`);
    return () => {
      live = false;
    };
  }, [from, to, q, user, state, minDur, sort, day, fp, win]);

  // keyboard: / to search, j/k to move, Esc to close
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
      } else if (e.key === "Escape") setSel(null);
      else if ((e.key === "j" || e.key === "k") && res?.hits.length) {
        const i = sel ? res.hits.findIndex((h) => h.key === sel.key) : -1;
        const n = e.key === "j" ? Math.min(res.hits.length - 1, i + 1) : Math.max(0, i - 1);
        setSel(res.hits[n]);
      }
    };
    window.addEventListener("keydown", on);
    return () => window.removeEventListener("keydown", on);
  }, [res, sel]);

  const maxDur = Math.max(1, ...(res?.hits ?? []).map((h) => h.durationMs ?? 0));
  const dayLabel = new Date(day).toLocaleDateString(undefined, { weekday: "short", day: "numeric", month: "short", year: "numeric" });
  const isToday = day === startOfDay(Date.now());

  return (
    <div className="flex h-[calc(100vh-52px)]">
      <div className="flex-1 min-w-0 flex flex-col">
        <div className="px-7 pt-5 pb-3 border-b border-steel-2">
          <div className="flex items-baseline gap-4 mb-3">
            <h1 className="text-[22px] font-semibold tracking-tight">Query history</h1>
            <span className="text-mist text-[13px]">Every SQL statement across all engines. A search covers one day at most.</span>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <div className="flex items-center border border-steel-3 rounded-md h-9 bg-steel-0">
              <button className="px-2.5 h-full text-mist hover:text-ink" aria-label="Previous day" onClick={() => { setDay(day - DAY); setWin(null); }}>
                ‹
              </button>
              <label className="relative h-full flex items-center px-1 font-medium text-[13.5px] num cursor-pointer">
                {isToday ? `Today, ${dayLabel}` : dayLabel}
                <input
                  type="date"
                  aria-label="Day"
                  className="absolute inset-0 opacity-0 cursor-pointer"
                  value={new Date(day - new Date(day).getTimezoneOffset() * 60000).toISOString().slice(0, 10)}
                  onChange={(e) => {
                    if (!e.target.value) return;
                    const [y, m, d] = e.target.value.split("-").map(Number);
                    setDay(new Date(y, m - 1, d).getTime());
                    setWin(null);
                  }}
                />
              </label>
              <button className="px-2.5 h-full text-mist hover:text-ink disabled:opacity-30" aria-label="Next day" disabled={isToday} onClick={() => { setDay(day + DAY); setWin(null); }}>
                ›
              </button>
            </div>
            <div className="h-9 flex items-center px-3 rounded-md bg-steel-1 text-[13px] num text-ink">
              {hhmm(from)} to {to === day + DAY ? "24:00" : hhmm(to)}
              {win && (
                <button className="ml-2 text-mist hover:text-ink" aria-label="Clear time window" onClick={() => setWin(null)}>
                  ✕
                </button>
              )}
            </div>
            <div className="relative flex-1 min-w-[320px]">
              <input
                ref={inputRef}
                value={typed}
                onChange={(e) => setTyped(e.target.value)}
                placeholder="Search SQL text, e.g. join sales.orders"
                aria-label="Search SQL text"
                className="w-full h-9 pl-3 pr-16 rounded-md border border-steel-3 bg-steel-0 code text-[13px] placeholder:font-sans placeholder:text-mist/80 focus:border-cool focus:outline-none"
              />
              <kbd className="absolute right-2 top-1/2 -translate-y-1/2 text-[11px] text-mist border border-steel-2 rounded px-1.5 py-0.5 bg-steel-1">/</kbd>
            </div>
            <select aria-label="User" value={user} onChange={(e) => setUser(e.target.value)} className="h-9 rounded-md border border-steel-3 bg-steel-0 px-2 text-[13px]">
              <option value="">All users</option>
              {(res?.facets.users ?? []).map(([u, n]) => (
                <option key={u} value={u}>
                  {u} ({n})
                </option>
              ))}
            </select>
            <select aria-label="Status" value={state} onChange={(e) => setState(e.target.value)} className="h-9 rounded-md border border-steel-3 bg-steel-0 px-2 text-[13px]">
              <option value="">All statuses</option>
              {["FINISHED", "FAILED", "RUNNING", "CANCELED"].map((s) => (
                <option key={s} value={s}>
                  {STATE_LABEL[s]}
                </option>
              ))}
            </select>
            <select aria-label="Duration" value={minDur} onChange={(e) => setMinDur(Number(e.target.value))} className="h-9 rounded-md border border-steel-3 bg-steel-0 px-2 text-[13px]">
              {DURATIONS.map(([l, v]) => (
                <option key={v} value={v}>
                  {l}
                </option>
              ))}
            </select>
            {fp && (
              <span className="h-9 inline-flex items-center gap-2 pl-3 pr-2 rounded-md bg-[var(--color-tint-cool)] text-[13px]">
                Runs of one query
                <button className="text-mist hover:text-ink px-1" aria-label="Show all queries" onClick={() => setFp("")}>
                  ✕
                </button>
              </span>
            )}
          </div>
          <div className="mt-3">
            <DayStrip day={day} hist={hist} from={from} to={to} onRange={(a, b) => setWin(a === day && b === day + DAY ? null : [a, b])} />
          </div>
        </div>

        <div className="px-7 py-2.5 flex items-center gap-4 text-[13px] border-b border-steel-2 bg-steel-1">
          {res ? (
            <span className="num">
              <span className="font-medium">{count(res.matched)}</span>
              <span className="text-mist"> of {count(res.inRange)} statements{q ? " match" : ""}</span>
              <span className="text-mist">, {res.elapsedMs < 1 ? "<1" : Math.round(res.elapsedMs)} ms</span>
              {res.sample && <span className="ml-3 px-1.5 py-0.5 rounded bg-[var(--color-tint-mark)] text-[var(--color-ink-mark)] text-[12px]">Sample data</span>}
            </span>
          ) : (
            <span className="text-mist">Searching…</span>
          )}
          <label className="ml-auto flex items-center gap-2 text-mist">
            Sort
            <select value={sort} onChange={(e) => setSort(e.target.value)} className="bg-transparent text-ink">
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
          <div className="px-7 py-12 max-w-xl">
            <h2 className="text-[16px] font-medium mb-1">Query history isn't available</h2>
            <p className="text-mist">
              {err.message} Statement search needs indexing turned on (<span className="code text-[12.5px]">ember.index.enabled=true</span>, the default).
            </p>
          </div>
        ) : (
          err && <div className="px-7 py-3 text-fail">{err.message}</div>
        )}
        <div className="flex-1 overflow-auto">
          <table className="w-full text-[13px] border-collapse">
            <thead className="sticky top-0 bg-steel-0 z-10">
              <tr className="text-mist text-[12px] text-left border-b border-steel-2">
                <th className="w-12 pl-7 py-2 font-medium" aria-label="Status" />
                <th className="py-2 pr-6 font-medium">SQL</th>
                <th className="py-2 pr-4 font-medium">User</th>
                <th className="py-2 pr-4 font-medium">Started</th>
                <th className="py-2 pr-4 font-medium text-right">Duration</th>
                <th className="py-2 pr-4 font-medium text-right">Read</th>
                <th className="py-2 pr-7 font-medium">Engine</th>
              </tr>
            </thead>
            <tbody>
              {res?.hits.map((h) => {
                const active = sel?.key === h.key && sel.appId === h.appId;
                return (
                  <tr
                    key={h.appId + h.key}
                    onClick={() => setSel(active ? null : h)}
                    aria-selected={active}
                    className={`border-b border-steel-2 cursor-pointer align-top ${active ? "bg-[var(--color-tint-cool)]" : "hover:bg-steel-1"}`}
                  >
                    <td className="pl-7 pr-3 pt-[14px]">
                      <StateDot state={h.state} />
                    </td>
                    <td className="py-2.5 pr-6 max-w-[680px] text-[12.5px] leading-[1.5] text-ink">
                      <SqlLines sql={h.sqlHead} snippet={h.snippet} />
                      {h.error && <div className="text-fail text-[12px] mt-1 truncate">{errorParts(h.error).summary}</div>}
                    </td>
                    <td className="py-2.5 pr-4 whitespace-nowrap">{h.user ?? <span className="text-mist">{h.sparkUser}</span>}</td>
                    <td className="py-2.5 pr-4 whitespace-nowrap num text-mist">{clock(h.submitted)}</td>
                    <td className="py-2.5 pr-4 text-right num whitespace-nowrap">
                      {h.durationMs != null ? (
                        <span className="inline-flex items-center gap-2 justify-end">
                          <span className="h-1.5 rounded-full" style={{ width: 4 + 44 * Math.sqrt(h.durationMs / maxDur), background: durationColor(h.durationMs, maxDur) }} />
                          {ms(h.durationMs)}
                        </span>
                      ) : (
                        <span className="text-run">running</span>
                      )}
                    </td>
                    <td className="py-2.5 pr-4 text-right num text-mist whitespace-nowrap">{bytes(h.inputBytes)}</td>
                    <td className="py-2.5 pr-7 code text-[12px] text-mist whitespace-nowrap" title={h.appId}>
                      {engineLabel(h.appId)}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
          {res && res.hits.length === 0 && (
            <div className="px-7 py-16 max-w-xl">
              <h2 className="text-[16px] font-medium mb-1">No statements match</h2>
              <p className="text-mist">
                Nothing on {dayLabel} between {hhmm(from)} and {to === day + DAY ? "24:00" : hhmm(to)} contains that text with these filters. Try a shorter fragment, another day, or clear a filter.
              </p>
            </div>
          )}
          {res && res.matched > res.hits.length && (
            <p className="px-7 py-4 text-mist text-[13px]">Showing the first {res.hits.length} of {count(res.matched)}. Narrow the time window or add text to see the rest.</p>
          )}
        </div>
      </div>
      {sel && <Detail row={sel} onClose={() => setSel(null)} />}
    </div>
  );
}

