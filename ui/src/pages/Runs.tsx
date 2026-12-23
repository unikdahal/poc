import { SearchInput } from "../components/SearchInput";
import { useEffect, useMemo, useRef, useState } from "react";
import { api, appBase, type RunRow } from "../api";
import { bytes, count, engineName, heat, ms, usd, when } from "../format";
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

const PAGE = 500;

function writeUrl(q: string, r: Range, severity: string, status: StatusFilter) {
  const u = new URLSearchParams(location.search);
  const set = (k: string, v: string | null) => (v ? u.set(k, v) : u.delete(k));
  set("q", q || null);
  set("from", r.from != null ? String(r.from) : null);
  set("to", r.to != null ? String(r.to) : null);
  set("severity", severity || null);
  set("status", status === "all" ? null : status);
  const qs = u.toString();
  history.replaceState(null, "", location.pathname + (qs ? `?${qs}` : ""));
}

type SortKey = "startTime" | "duration" | "costUsd" | "findings" | "name" | "inputBytes";
type StatusFilter = "all" | "running" | "abrupt" | "flagged";
const STATUS: StatusFilter[] = ["all", "running", "abrupt", "flagged"];

export function RunsPage() {
  const [q, setQ] = useState(() => new URLSearchParams(location.search).get("q") ?? "");
  const [severity, setSeverity] = useState(() => new URLSearchParams(location.search).get("severity") ?? "");
  const [statusFilter, setStatusFilter] = useState<StatusFilter>(() => {
    const s = new URLSearchParams(location.search).get("status") as StatusFilter;
    return STATUS.includes(s) ? s : "all";
  });
  const [limit, setLimit] = useState(PAGE);
  const [selected, setSelected] = useState<string | null>(null);
  const [range, setRange] = useState<Range>(() => {
    const u = new URLSearchParams(location.search);
    return { from: num(u.get("from")), to: num(u.get("to")) };
  });
  const [sort, setSort] = useState<{ key: SortKey; desc: boolean }>({ key: "startTime", desc: true });
  const searchRef = useRef<HTMLInputElement | null>(null);

  const runs = useLoad(() => api.runs(q, severity, range.from, range.to, limit), [q, severity, range.from, range.to, limit]);
  const days = useLoad(api.runDays, []);
  const marks = useMemo(() => new Set((days.data ?? []).map((d) => d.day)), [days.data]);
  useEffect(() => writeUrl(q, range, severity, statusFilter), [q, range, severity, statusFilter]);
  useEffect(() => { setLimit(PAGE); setSelected(null); }, [q, severity, range]);

  const allRows = runs.data ?? [];

  const counts = useMemo(() => {
    let running = 0;
    let abrupt = 0;
    let failedTasks = 0;
    let flagged = 0;
    let totalCost = 0;
    let totalInput = 0;
    let totalShuffle = 0;
    for (const r of allRows) {
      if (!r.completed && !r.incomplete) running++;
      if (r.incomplete) abrupt++;
      if (r.failedTasks) failedTasks++;
      if (r.severity === "CRITICAL" || r.severity === "WARN") flagged++;
      totalCost += r.costUsd ?? 0;
      totalInput += r.inputBytes ?? 0;
      totalShuffle += r.shuffleBytes ?? 0;
    }
    return { running, abrupt, failedTasks, flagged, totalCost, totalInput, totalShuffle };
  }, [allRows]);

  const rows = useMemo(() => {
    const filtered = allRows.filter((r) => {
      if (statusFilter === "running") return !r.completed && !r.incomplete;
      if (statusFilter === "abrupt") return Boolean(r.incomplete);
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

  const maxDur = useMemo(() => rows.reduce((m, r) => Math.max(m, r.duration ?? 0), 1), [rows]);
  // the server stops at `limit`: say so instead of passing it off as the total
  const more = allRows.length >= limit;

  // keyboard: / to search, j/k to move, Enter to open
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const el = e.target as HTMLElement | null;
      if (e.ctrlKey || e.metaKey || e.altKey || document.querySelector('[aria-modal="true"]') || (el && /^(INPUT|TEXTAREA|SELECT)$/.test(el.tagName))) return;
      if (e.key === "/") {
        e.preventDefault();
        searchRef.current?.focus();
      } else if ((e.key === "j" || e.key === "k") && rows.length) {
        e.preventDefault();
        const at = rows.findIndex((r) => rowKey(r) === selected);
        const next = rows[Math.min(rows.length - 1, Math.max(0, at + (e.key === "j" ? 1 : -1)))];
        setSelected(rowKey(next));
        document.getElementById(`engine-${rowKey(next)}`)?.scrollIntoView({ block: "nearest" });
      } else if (e.key === "Enter" && selected && !(el && /^(BUTTON|A|SUMMARY)$/.test(el.tagName))) {
        const r = rows.find((r) => rowKey(r) === selected);
        if (r) navigate(`/history/${appBase(r.id, r.attemptId)}/overview/`);
      } else if (e.key === "Escape") setSelected(null);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [rows, selected]);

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
          <SearchInput
            ref={searchRef}
            id="q"
            value={q}
            remote onCommit={setQ}
            placeholder="Search engine, user, tag, table… (/)"
            className="w-64 sm:w-72 h-[34px] bg-steel-0 border border-steel-3 rounded-md px-3 text-[13px] placeholder:text-mist/70 focus:border-cool"
          />
          <button className="control" disabled={runs.loading || days.loading} onClick={() => { runs.reload(); days.reload(); }}>Refresh</button>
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

      {/* KPI Strip */}
      <section className="grid grid-cols-2 lg:grid-cols-4 gap-3 mb-5">
        <Stat
          label={more ? "Newest engines" : "Engines"}
          value={count(allRows.length)}
          sub={counts.running > 0 ? `${counts.running} running` : "none running"}
          tone={counts.running > 0 ? "ok" : "default"}
        />
        <Stat
          label="With findings"
          value={count(counts.flagged)}
          sub={`${count(counts.failedTasks)} had failed tasks · ${count(counts.abrupt)} ended abruptly`}
          tone={counts.flagged > 0 ? "warn" : "default"}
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
              ["running", `Running (${counts.running})`],
              ["abrupt", `Ended abruptly (${counts.abrupt})`],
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
              {rows.map((r) => <RunLine key={rowKey(r)} r={r} maxDur={maxDur} selected={rowKey(r) === selected} />)}
            </tbody>
          </table>
          {more && (
            <div className="more-rows">
              <span>These are the newest {count(allRows.length)} that match. The figures above cover only them.</span>
              <button className="control" disabled={runs.loading} onClick={() => setLimit((n) => n * 2)}>{runs.loading ? "Loading…" : "Load more"}</button>
            </div>
          )}
        </div>
      )}

    </div>
  );
}

const rowKey = (r: RunRow) => `${r.id}/${r.attemptId ?? ""}`;

function RunLine({ r, maxDur, selected }: { r: RunRow; maxDur: number; selected: boolean }) {
  const base = appBase(r.id, r.attemptId);
  const to = `/history/${base}/overview/`;
  const isRunning = !r.completed && !r.incomplete;
  const durPct = Math.max(4, Math.min(100, ((r.duration ?? 0) / maxDur) * 100));

  return (
    <tr
      id={`engine-${rowKey(r)}`}
      aria-selected={selected}
      className="cursor-pointer"
      onClick={(e) => (e.metaKey || e.ctrlKey ? window.open(withBase(to)) : navigate(to))}
    >
      <td>
        <SeverityMark severity={r.indexed ? r.severity : null} />
      </td>
      <td className="max-w-[420px]">
        <div className="flex items-center gap-2">
          <a
            href={withBase(to)}
            onClick={(e) => e.preventDefault()}
            title={r.name}
            className="font-medium hover:underline decoration-steel-3 underline-offset-4 truncate"
          >
            {engineName(r.name)}
          </a>
          {isRunning && (
            <span className="inline-flex items-center gap-1 px-1.5 py-0.2 rounded-full bg-[var(--color-tint-cool)] text-run text-[10.5px] font-semibold shrink-0">
              <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />
              LIVE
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
            onClick={() => navigate(`/?app=${encodeURIComponent(r.id)}`)}
            className="px-2 py-0.5 rounded border border-steel-2 bg-steel-0 hover:border-steel-3 text-mist hover:text-ink"
            title="View this engine in query history"
          >
            History
          </button>
        </div>
      </td>
    </tr>
  );
}
