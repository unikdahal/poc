import { useMemo, useState } from "react";
import { api, appBase, type RunRow } from "../api";
import { bytes, count, ms, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate, withBase } from "../router";
import { Empty, ErrorNote, Loading, SeverityMark } from "../components/ui";

type SortKey = "startTime" | "duration" | "costUsd" | "findings" | "name";

export function RunsPage() {
  const [q, setQ] = useState(() => new URLSearchParams(location.search).get("q") ?? "");
  const [severity, setSeverity] = useState("");
  const [sort, setSort] = useState<{ key: SortKey; desc: boolean }>({ key: "startTime", desc: true });
  const runs = useLoad(() => api.runs(q, severity), [q, severity], 10_000);

  const rows = useMemo(() => {
    const r = [...(runs.data ?? [])];
    const k = sort.key;
    r.sort((a, b) => {
      const x = (a[k] ?? -1) as number | string;
      const y = (b[k] ?? -1) as number | string;
      const c = x < y ? -1 : x > y ? 1 : 0;
      return sort.desc ? -c : c;
    });
    return r;
  }, [runs.data, sort]);

  const totalCost = rows.reduce((s, r) => s + (r.costUsd ?? 0), 0);
  const flagged = rows.filter((r) => r.severity === "CRITICAL" || r.severity === "WARN").length;

  const th = (key: SortKey, label: string, right = false) => (
    <th className={right ? "r" : ""} aria-sort={sort.key === key ? (sort.desc ? "descending" : "ascending") : "none"}>
      <button onClick={() => setSort((s) => ({ key, desc: s.key === key ? !s.desc : true }))} className="hover:text-ink">
        {label}
        {sort.key === key && <span aria-hidden>{sort.desc ? " ↓" : " ↑"}</span>}
      </button>
    </th>
  );

  return (
    <div className="max-w-[1400px]">
      <header className="flex flex-wrap items-end gap-x-10 gap-y-4 mb-6">
        <div>
          <h1 className="text-[28px] font-semibold tracking-tight leading-none mb-2">Engines</h1>
          <p className="text-mist num">
            {count(rows.length)} shown, {count(flagged)} with problems, {usd(totalCost)} estimated compute
          </p>
        </div>
        <div className="flex gap-3 items-center ml-auto">
          <label className="sr-only" htmlFor="q">
            Search runs
          </label>
          <input
            id="q"
            value={q}
            onChange={(e) => setQ(e.target.value)}
            placeholder="Search by name, user, tag or table"
            className="w-80 bg-steel-1 border border-steel-3 rounded-md px-3 py-1.5 placeholder:text-mist/70"
          />
          <select
            aria-label="Filter by severity"
            value={severity}
            onChange={(e) => setSeverity(e.target.value)}
            className="bg-steel-1 border border-steel-3 rounded-md px-2 py-1.5"
          >
            <option value="">All runs</option>
            <option value="CRITICAL">Critical problems</option>
            <option value="WARN">Warnings</option>
            <option value="NONE">No findings</option>
          </select>
        </div>
      </header>
      {runs.error && <ErrorNote error={runs.error} />}
      {runs.loading && !runs.data ? (
        <Loading what="runs" />
      ) : rows.length === 0 ? (
        <Empty title={q || severity ? "No runs match" : "No runs yet"}>
          {q || severity
            ? "Try a shorter search, or clear the severity filter."
            : "Ember shows every Spark application in the configured log directory (spark.history.fs.logDirectory). Point Spark's event log there and runs appear within one scan interval."}
        </Empty>
      ) : (
        <table className="grid-table">
          <thead>
            <tr>
              <th aria-label="Severity" className="w-6" />
              {th("name", "Application")}
              <th>User</th>
              {th("startTime", "Started")}
              {th("duration", "Duration", true)}
              <th className="r">Data read</th>
              {th("costUsd", "Est. cost", true)}
              {th("findings", "Findings", true)}
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <RunLine key={`${r.id}/${r.attemptId ?? ""}`} r={r} />
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

function RunLine({ r }: { r: RunRow }) {
  const to = `/history/${appBase(r.id, r.attemptId)}/`;
  return (
    <tr className="cursor-pointer" onClick={(e) => (e.metaKey || e.ctrlKey ? window.open(withBase(to)) : navigate(to))}>
      <td>
        <SeverityMark severity={r.indexed ? r.severity : null} />
      </td>
      <td className="max-w-[420px]">
        <a href={withBase(to)} onClick={(e) => e.preventDefault()} className="font-medium hover:underline decoration-steel-3 underline-offset-4">
          {r.name}
        </a>
        <div className="text-mist text-[12.5px] truncate">
          {r.id}
          {r.attemptId ? ` attempt ${r.attemptId}` : ""}
          {!r.completed && !r.incomplete && <span className="ml-2 text-heat-4">running</span>}
          {r.incomplete && <span className="ml-2 text-mist" title="The log ends without SparkListenerApplicationEnd: the driver was stopped before it could write one">ended abruptly</span>}
          {r.completed && r.status === "FAILED" && <span className="ml-2 text-heat-3">failed</span>}
        </div>
      </td>
      <td className="text-mist">{r.user}</td>
      <td className="num text-mist whitespace-nowrap">{when(r.startTime)}</td>
      <td className="r num">{ms(r.duration)}</td>
      <td className="r num text-mist">{r.indexed ? bytes(r.inputBytes) : "…"}</td>
      <td className="r num">{r.indexed ? usd(r.costUsd) : "…"}</td>
      <td className="r num">{r.indexed ? (r.findings ? r.findings : <span className="text-mist">none</span>) : <span className="text-mist">pending</span>}</td>
    </tr>
  );
}
