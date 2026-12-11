import { useEffect, useMemo, useRef, useState } from "react";
import { api, appBase, type RunRow } from "../api";
import { bytes, count, heat, ms, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate, withBase } from "../router";
import { CopyButton, Empty, ErrorNote, Loading, SeverityMark, Stat } from "../components/ui";
import { DateRangePicker, dayOf, rangePhrase, type Range } from "../components/DateRange";

/** Runs started per day; a bar picks that day, the picked range is lit. */
function RunsPerDay({ days, range, onPick }: { days: { day: number; runs: number }[]; range: Range; onPick: (r: Range) => void }) {
  if (days.length === 0) return null;
  const today = dayOf(Date.now());
  const first = today - 29 * 86_400_000;
  const byDay = new Map(days.map((d) => [d.day, d.runs]));
  const cols: { day: number; runs: number }[] = [];
  for (let d = dayOf(first); d <= today; d = dayOf(d + 36 * 3_600_000)) cols.push({ day: d, runs: byDay.get(d) ?? 0 });
  const max = Math.max(1, ...cols.map((c) => c.runs));
  const lit = (d: number) => (range.from == null || d + 86_400_000 > range.from) && (range.to == null || d < range.to);
  const any = range.from != null || range.to != null;
  return (
    <section aria-label="Engines started per day" className="card p-4 mb-5">
      <div className="flex items-end gap-[3px] h-14">
        {cols.map((c) => (
          <button
            key={c.day}
            onClick={() => onPick({ from: c.day, to: c.day + 86_400_000 })}
            title={`${new Date(c.day).toDateString()}: ${count(c.runs)} engines`}
            aria-label={`${new Date(c.day).toDateString()}, ${c.runs} engines`}
            className="flex-1 h-full flex items-end group"
          >
            <span
              className="w-full rounded-t-[2px] group-hover:brightness-110 transition-opacity"
              style={{
                height: c.runs ? `${Math.max(8, (c.runs / max) * 100)}%` : 2,
                background: c.runs ? (any && !lit(c.day) ? "var(--color-steel-3)" : "var(--color-heat-2)") : "var(--color-steel-2)",
              }}
            />
          </button>
        ))}
      </div>
      <div className="flex justify-between text-[11.5px] text-mist num mt-1.5">
        <span>{new Date(cols[0].day).toLocaleDateString(undefined, { month: "short", day: "numeric" })}</span>
        <span>Engines started per day (last 30 days) · click a bar to filter</span>
        <span>today</span>
      </div>
    </section>
  );
}

const num = (v: string | null) => (v != null && v !== "" && !isNaN(+v) ? +v : null);

function writeUrl(q: string, r: Range) {
  const u = new URLSearchParams(location.search);
  const set = (k: string, v: string | null) => (v ? u.set(k, v) : u.delete(k));
  set("q", q || null);
  set("from", r.from != null ? String(r.from) : null);
  set("to", r.to != null ? String(r.to) : null);
  const qs = u.toString();
  history.replaceState(null, "", location.pathname + (qs ? `?${qs}` : ""));
}

type SortKey = "startTime" | "duration" | "costUsd" | "findings" | "name" | "inputBytes";
type StatusFilter = "all" | "running" | "failed" | "flagged";

export function RunsPage() {
  const [q, setQ] = useState(() => new URLSearchParams(location.search).get("q") ?? "");
  const [severity, setSeverity] = useState("");
  const [statusFilter, setStatusFilter] = useState<StatusFilter>("all");
  const [compareIds, setCompareIds] = useState<string[]>([]);
  const [range, setRange] = useState<Range>(() => {
    const u = new URLSearchParams(location.search);
    return { from: num(u.get("from")), to: num(u.get("to")) };
  });
  const [sort, setSort] = useState<{ key: SortKey; desc: boolean }>({ key: "startTime", desc: true });
  const searchRef = useRef<HTMLInputElement | null>(null);

  const [search, setSearch] = useState(q);
  useEffect(() => {
    const timer = setTimeout(() => setSearch(q), 220);
    return () => clearTimeout(timer);
  }, [q]);
  const runs = useLoad(() => api.runs(search, severity, range.from, range.to), [search, severity, range.from, range.to], 10_000);
  const days = useLoad(api.runDays, [], 60_000);
  const marks = useMemo(() => new Set((days.data ?? []).map((d) => d.day)), [days.data]);
  useEffect(() => writeUrl(q, range), [q, range]);

  // `/` focuses search
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
      if (e.key === "/") {
        e.preventDefault();
        searchRef.current?.focus();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const allRows = runs.data ?? [];
  const liveEngines = useMemo(() => allRows.filter((r) => !r.completed && !r.incomplete), [allRows]);

  const counts = useMemo(() => {
    let running = 0;
    let failed = 0;
    let flagged = 0;
    let totalCost = 0;
    let totalInput = 0;
    let totalShuffle = 0;
    for (const r of allRows) {
      if (!r.completed && !r.incomplete) running++;
      if ((r.completed && r.status === "FAILED") || r.incomplete) failed++;
      if (r.severity === "CRITICAL" || r.severity === "WARN") flagged++;
      totalCost += r.costUsd ?? 0;
      totalInput += r.inputBytes ?? 0;
      totalShuffle += r.shuffleBytes ?? 0;
    }
    return { running, failed, flagged, totalCost, totalInput, totalShuffle };
  }, [allRows]);

  const rows = useMemo(() => {
    const filtered = allRows.filter((r) => {
      if (statusFilter === "running") return !r.completed && !r.incomplete;
      if (statusFilter === "failed") return (r.completed && r.status === "FAILED") || Boolean(r.incomplete);
      if (statusFilter === "flagged") return r.severity === "CRITICAL" || r.severity === "WARN";
      return true;
    });
    const k = sort.key;
    filtered.sort((a, b) => {
      const x = (a[k] ?? -1) as number | string;
      const y = (b[k] ?? -1) as number | string;
      const c = x < y ? -1 : x > y ? 1 : 0;
      return sort.desc ? -c : c;
    });
    return filtered;
  }, [allRows, statusFilter, sort]);

  const maxDur = useMemo(() => Math.max(1, ...rows.map((r) => r.duration ?? 0)), [rows]);

  const toggleCompare = (id: string) => {
    setCompareIds((prev) => {
      if (prev.includes(id)) return prev.filter((x) => x !== id);
      if (prev.length >= 2) return [prev[1], id];
      return [...prev, id];
    });
  };

  const th = (key: SortKey, label: string, right = false) => (
    <th className={right ? "r" : ""} aria-sort={sort.key === key ? (sort.desc ? "descending" : "ascending") : "none"}>
      <button onClick={() => setSort((s) => ({ key, desc: s.key === key ? !s.desc : true }))} className="hover:text-ink">
        {label}
        {sort.key === key && <span aria-hidden>{sort.desc ? " ↓" : " ↑"}</span>}
      </button>
    </th>
  );

  return (
    <div className="max-w-[1440px] mx-auto pb-16">
      {/* Header */}
      <header className="flex flex-wrap items-end justify-between gap-4 mb-5">
        <div>
          <h1 className="text-[26px] font-semibold tracking-tight leading-tight">Engines</h1>
          <p className="text-mist text-[13px] mt-0.5">
            Spark applications {rangePhrase(range) || "in the log directory"}
          </p>
        </div>
        <div className="flex flex-wrap gap-2 items-center">
          <label className="sr-only" htmlFor="q">
            Search engines
          </label>
          <input
            ref={searchRef}
            id="q"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            placeholder="Search engine, user, tag, table… (/)"
            className="w-64 sm:w-72 h-[34px] bg-steel-0 border border-steel-3 rounded-md px-3 text-[13px] placeholder:text-mist/70 focus:border-cool"
          />
          <DateRangePicker value={range} onChange={setRange} marks={marks} />
          <select
            aria-label="Filter by severity"
            value={severity}
            onChange={(e) => setSeverity(e.target.value)}
            className="h-[34px] bg-steel-0 border border-steel-3 rounded-md px-2.5 text-[13px]"
          >
            <option value="">All severities</option>
            <option value="CRITICAL">Critical</option>
            <option value="WARN">Warning</option>
            <option value="NONE">Clean</option>
          </select>
        </div>
      </header>

      {/* Pinned Live Engines Control Plane (for long-running shared engines) */}
      {liveEngines.length > 0 && statusFilter !== "failed" && (
        <section aria-label="Active long-running engines" className="mb-6">
          <div className="flex items-center justify-between mb-2.5">
            <div className="flex items-center gap-2">
              <span className="w-2 h-2 rounded-full bg-run animate-pulse" />
              <h2 className="text-[14px] font-semibold tracking-tight">
                Live Engines ({liveEngines.length})
              </h2>
              <span className="text-[12px] text-mist hidden sm:inline">
                Refreshes every 10 seconds
              </span>
            </div>
          </div>
          <div className="grid sm:grid-cols-2 xl:grid-cols-3 gap-3.5">
            {liveEngines.slice(0, 6).map((eng) => {
              const base = appBase(eng.id, eng.attemptId);
              const uptime = Math.max(eng.duration ?? 0, Date.now() - eng.startTime);
              return (
                <div
                  key={`${eng.id}/${eng.attemptId ?? ""}`}
                  className="card p-4 border-l-4 border-l-[var(--color-run)] flex flex-col justify-between gap-3 hover:border-steel-3 transition-colors"
                >
                  <div>
                    <div className="flex items-start justify-between gap-2">
                      <div className="min-w-0">
                        <div className="flex items-center gap-2">
                          <button
                            type="button"
                            onClick={() => navigate(`/history/${base}/SQL/`)}
                            className="font-semibold text-[15px] hover:underline truncate text-left"
                          >
                            {eng.name}
                          </button>
                          <span className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded-full bg-[var(--color-tint-cool)] text-run text-[10px] font-semibold shrink-0">
                            <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />
                            LIVE
                          </span>
                        </div>
                        <div className="flex items-center gap-2 text-[11.5px] text-mist mt-0.5">
                          <span className="code truncate">{eng.id}</span>
                          <CopyButton text={eng.id} label="Copy" copiedLabel="Copied" className="py-0 px-1 text-[10px]" />
                        </div>
                      </div>
                      {eng.severity && eng.severity !== "NONE" && <SeverityMark severity={eng.severity} label />}
                    </div>

                    <div className="grid grid-cols-3 gap-2 mt-3 pt-3 border-t border-steel-2 text-[12px]">
                      <div>
                        <div className="text-[11px] text-mist">Uptime</div>
                        <div className="num font-semibold text-ink">{ms(uptime)}</div>
                      </div>
                      <div>
                        <div className="text-[11px] text-mist">Data read</div>
                        <div className="num font-semibold text-ink">
                          {eng.inputBytes != null ? bytes(eng.inputBytes) : "—"}
                        </div>
                        {eng.spillBytes ? (
                          <div className="text-[10.5px] text-fail num">{bytes(eng.spillBytes)} spill</div>
                        ) : null}
                      </div>
                      <div>
                        <div className="text-[11px] text-mist">Tasks / Cost</div>
                        <div className="num font-semibold text-ink">
                          {eng.tasks != null ? count(eng.tasks) : "—"}
                          {eng.costUsd != null && eng.costUsd > 0 ? ` · ${usd(eng.costUsd)}` : ""}
                        </div>
                        {eng.failedTasks ? (
                          <div className="text-[10.5px] text-fail num">{count(eng.failedTasks)} failed</div>
                        ) : (
                          <div className="text-[10.5px] text-mist">{eng.user}</div>
                        )}
                      </div>
                    </div>
                  </div>

                  <div className="flex flex-wrap items-center gap-1.5 pt-2 border-t border-steel-2/80 text-[12px]">
                    <button
                      type="button"
                      onClick={() => navigate(`/history/${base}/SQL/`)}
                      className="px-2.5 py-1 rounded-md bg-ink text-steel-0 font-medium hover:opacity-90"
                    >
                      Live SQL →
                    </button>
                    <button
                      type="button"
                      onClick={() => navigate(`/?app=${encodeURIComponent(eng.id)}`)}
                      className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-1 hover:border-steel-3 text-ink"
                    >
                      Query Stream
                    </button>
                    <button
                      type="button"
                      onClick={() => navigate(`/history/${base}/executors/`)}
                      className="px-2 py-1 rounded-md text-mist hover:text-ink hover:bg-steel-1"
                    >
                      Executors
                    </button>
                    <button
                      type="button"
                      onClick={() => navigate(`/history/${base}/diagnosis/`)}
                      className="px-2 py-1 rounded-md text-mist hover:text-ink hover:bg-steel-1 ml-auto"
                    >
                      Health
                    </button>
                  </div>
                </div>
              );
            })}
          </div>
        </section>
      )}

      {/* KPI Strip */}
      <section className="grid grid-cols-2 lg:grid-cols-4 gap-3 mb-5">
        <Stat
          label="Engines"
          value={count(allRows.length)}
          sub={counts.running > 0 ? `${counts.running} live right now` : "all completed"}
          tone={counts.running > 0 ? "ok" : "default"}
        />
        <Stat
          label="Flagged / Failed"
          value={count(counts.flagged + counts.failed)}
          sub={`${count(counts.flagged)} with findings · ${count(counts.failed)} failed`}
          tone={counts.failed > 0 ? "fail" : counts.flagged > 0 ? "warn" : "default"}
        />
        <Stat
          label="Data processed"
          value={bytes(counts.totalInput)}
          sub={counts.totalShuffle > 0 ? `${bytes(counts.totalShuffle)} shuffled` : "across indexed engines"}
        />
        <Stat
          label="Estimated compute"
          value={usd(counts.totalCost)}
          sub="from core-hours & memory-hours"
        />
      </section>

      {days.data && <RunsPerDay days={days.data} range={range} onPick={setRange} />}

      {/* Status Filter Pills */}
      <div className="flex flex-wrap items-center justify-between gap-2 mb-3 text-[12.5px]">
        <div className="flex flex-wrap items-center gap-1.5">
          {(
            [
              ["all", `All (${allRows.length})`],
              ["running", `Live (${counts.running})`],
              ["failed", `Failed (${counts.failed})`],
              ["flagged", `With findings (${counts.flagged})`],
            ] as [StatusFilter, string][]
          ).map(([id, label]) => (
            <button
              key={id}
              type="button"
              onClick={() => setStatusFilter(id)}
              className={`px-3 py-1 rounded-full border transition-colors ${
                statusFilter === id
                  ? "border-ink bg-steel-2 text-ink font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              {label}
            </button>
          ))}
        </div>
        {compareIds.length > 0 && (
          <button
            type="button"
            onClick={() => setCompareIds([])}
            className="text-mist hover:text-ink text-[12px]"
          >
            Clear selection ({compareIds.length}/2)
          </button>
        )}
      </div>

      {runs.error && <ErrorNote error={runs.error} />}
      {runs.loading && !runs.data ? (
        <Loading what="engines" />
      ) : rows.length === 0 ? (
        <Empty title={q || severity || statusFilter !== "all" || range.from != null || range.to != null ? "No engines match" : "No engines yet"}>
          {range.from != null || range.to != null
            ? `Nothing ran ${rangePhrase(range)}${q || severity ? " that matches the search" : ""}. Pick other dates, or Any time.`
            : q || severity || statusFilter !== "all"
              ? "Try clearing one of the active filters."
              : "Ember shows every Spark application in spark.history.fs.logDirectory. Point Spark's event log there and engines appear within one scan interval."}
        </Empty>
      ) : (
        <div className="card overflow-x-auto">
          <table className="grid-table">
            <thead>
              <tr>
                <th className="w-8" aria-label="Select to compare" />
                <th aria-label="Severity" className="w-6" />
                {th("name", "Engine")}
                <th>User</th>
                {th("startTime", "Started")}
                {th("duration", "Uptime / Dur", true)}
                {th("inputBytes", "I/O & Spill", true)}
                {th("costUsd", "Est. cost", true)}
                {th("findings", "Health", true)}
                <th className="r">Quick jump</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => (
                <RunLine
                  key={`${r.id}/${r.attemptId ?? ""}`}
                  r={r}
                  maxDur={maxDur}
                  checked={compareIds.includes(r.id)}
                  onToggleCompare={() => toggleCompare(r.id)}
                />
              ))}
            </tbody>
          </table>
        </div>
      )}

      {/* Floating Compare Dock */}
      {compareIds.length > 0 && (
        <div className="fixed bottom-5 left-1/2 -translate-x-1/2 z-40 flex items-center gap-3 px-4 py-2.5 rounded-full border border-steel-3 bg-steel-0 shadow-xl text-[13px]">
          <span className="text-mist">
            {compareIds.length === 1 ? "Select 1 more engine to compare" : "2 engines selected for diff"}
          </span>
          <span className="code text-[11.5px] text-ink hidden sm:inline">
            {compareIds.join(" vs ")}
          </span>
          <button
            type="button"
            disabled={compareIds.length < 2}
            onClick={() =>
              navigate(
                `/compare?base=${encodeURIComponent(compareIds[0])}&target=${encodeURIComponent(compareIds[1])}`,
              )
            }
            className="px-3.5 py-1 rounded-full bg-ink text-steel-0 font-medium disabled:opacity-40"
          >
            Compare engines →
          </button>
          <button
            type="button"
            onClick={() => setCompareIds([])}
            className="text-mist hover:text-ink px-1"
            title="Clear selection"
          >
            ×
          </button>
        </div>
      )}
    </div>
  );
}

function RunLine({
  r,
  maxDur,
  checked,
  onToggleCompare,
}: {
  r: RunRow;
  maxDur: number;
  checked: boolean;
  onToggleCompare: () => void;
}) {
  const base = appBase(r.id, r.attemptId);
  const to = `/history/${base}/SQL/`;
  const isRunning = !r.completed && !r.incomplete;
  const isFailed = r.completed && r.status === "FAILED";
  const durPct = Math.max(4, Math.min(100, ((r.duration ?? 0) / maxDur) * 100));

  return (
    <tr
      className={`cursor-pointer ${checked ? "bg-[var(--color-tint-cool)]/50" : ""}`}
      onClick={(e) => (e.metaKey || e.ctrlKey ? window.open(withBase(to)) : navigate(to))}
    >
      <td onClick={(e) => e.stopPropagation()}>
        <input
          type="checkbox"
          checked={checked}
          onChange={onToggleCompare}
          aria-label={`Select ${r.name} to compare`}
          className="rounded border-steel-3 cursor-pointer accent-[var(--color-cool)]"
        />
      </td>
      <td>
        <SeverityMark severity={r.indexed ? r.severity : null} />
      </td>
      <td className="max-w-[420px]">
        <div className="flex items-center gap-2">
          <a
            href={withBase(to)}
            onClick={(e) => e.preventDefault()}
            className="font-medium hover:underline decoration-steel-3 underline-offset-4 truncate"
          >
            {r.name}
          </a>
          {isRunning && (
            <span className="inline-flex items-center gap-1 px-1.5 py-0.2 rounded-full bg-[var(--color-tint-cool)] text-run text-[10.5px] font-semibold shrink-0">
              <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />
              LIVE
            </span>
          )}
          {isFailed && (
            <span className="px-1.5 py-0.2 rounded-full bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] text-[10.5px] font-semibold shrink-0">
              FAILED
            </span>
          )}
          {r.incomplete && (
            <span
              className="px-1.5 py-0.2 rounded-full bg-steel-2 text-mist text-[10.5px] font-medium shrink-0"
              title="The log ends without SparkListenerApplicationEnd"
            >
              ABRUPT
            </span>
          )}
        </div>
        <div className="flex items-center gap-2 text-mist text-[12px] mt-0.5">
          <span className="code truncate">{r.id}</span>
          {r.attemptId && <span className="text-faint">att {r.attemptId}</span>}
          <CopyButton text={r.id} label="Copy ID" copiedLabel="Copied" className="py-0 px-1.5 text-[10.5px] opacity-60 hover:opacity-100" />
        </div>
      </td>
      <td className="text-mist text-[13px]">{r.user}</td>
      <td className="num text-mist text-[12.5px] whitespace-nowrap">{when(r.startTime)}</td>
      <td className="r num">
        <div className="flex items-center justify-end gap-2">
          <div className="w-12 h-1.5 rounded-full bg-steel-2 overflow-hidden hidden sm:block">
            <div
              className="h-full rounded-full"
              style={{
                width: `${durPct}%`,
                background: heat(0.2 + 0.8 * (durPct / 100)),
              }}
            />
          </div>
          <span className="whitespace-nowrap">{ms(r.duration)}</span>
        </div>
      </td>
      <td className="r num text-[12.5px]">
        {r.indexed ? (
          <div>
            <div className="text-ink">{bytes(r.inputBytes)}</div>
            <div className="text-[11px] text-mist">
              {r.spillBytes ? (
                <span className="text-fail font-medium">{bytes(r.spillBytes)} spill</span>
              ) : r.shuffleBytes ? (
                <span>{bytes(r.shuffleBytes)} shuf</span>
              ) : (
                "—"
              )}
            </div>
          </div>
        ) : (
          <span className="text-mist">…</span>
        )}
      </td>
      <td className="r num font-medium">{r.indexed ? usd(r.costUsd) : "…"}</td>
      <td className="r num">
        {r.indexed ? (
          r.findings ? (
            <SeverityMark severity={r.severity} label />
          ) : (
            <span className="text-mist text-[12px]">Clean</span>
          )
        ) : (
          <span className="text-mist text-[12px]">pending</span>
        )}
      </td>
      <td className="r whitespace-nowrap" onClick={(e) => e.stopPropagation()}>
        <div className="inline-flex items-center gap-1 text-[11.5px]">
          <button
            type="button"
            onClick={() => navigate(`/history/${base}/SQL/`)}
            className="px-2 py-0.5 rounded border border-steel-2 bg-steel-1 hover:border-steel-3 text-ink font-medium"
          >
            SQL
          </button>
          <button
            type="button"
            onClick={() => navigate(`/?app=${encodeURIComponent(r.id)}`)}
            className="px-2 py-0.5 rounded border border-steel-2 bg-steel-0 hover:border-steel-3 text-mist hover:text-ink"
            title="View this engine in Live Query Stream"
          >
            Stream
          </button>
        </div>
      </td>
    </tr>
  );
}
