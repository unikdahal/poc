import { useEffect, useState } from "react";
import { SearchInput } from "../components/SearchInput";
import { TimeWindowPicker, initWindow, makePresetWindow } from "../components/TimeWindowPicker";
import { ErrorNote, Link } from "../components/ui";
import { Icon } from "../components/Icon";
import { count, ms, when } from "../format";
import { eventPath, searchRecovered, statementPath, type RecoverySearch } from "../queries";
import { withBase } from "../router";
import { Copy, Metric, Views } from "./FailureTools";
import "./failures.css";

export default function RecoveredPage({ search }: { search: string }) {
  const init = new URLSearchParams(search);
  const [slot, setSlot] = useState(() => initWindow(init));
  const [filters, setFilters] = useState({
    q: init.get("q") ?? "", app: init.get("app") ?? "", user: init.get("user") ?? "",
    min: init.get("min") ?? "", fp: init.get("fp") ?? "",
  });
  const [sort, setSort] = useState(init.get("sort") ?? "failedTasks");
  const [data, setData] = useState<RecoverySearch | null>(null);
  const [error, setError] = useState("");
  const [limit, setLimit] = useState(50);
  const params = new URLSearchParams({ from: String(slot.from), to: String(slot.to), sort });
  for (const [k, v] of Object.entries(filters)) if (v) params.set(k, v);
  const path = withBase(`/failures/recovered?${params}`);
  const refresh = () => setSlot(slot.presetMs ? makePresetWindow(slot.presetMs) : { ...slot });
  useEffect(() => {
    const c = new AbortController();
    history.replaceState(null, "", path);
    setData(null);
    setError("");
    searchRecovered({ ...filters, from: slot.from, to: slot.to, minDurationMs: Number(filters.min), state: "FINISHED", sort, limit }, c.signal)
      .then(d => { if (!c.signal.aborted) setData(d); })
      .catch(e => { if (!c.signal.aborted) setError(e.message); });
    return () => c.abort();
  }, [slot, sort, filters, path, limit]);

  return <div className="failures">
    <div className="activity-bar failure-heading">
      <h1>Failure explorer</h1>
      <div className="flex items-center flex-wrap gap-2">
        <TimeWindowPicker value={slot} onChange={next => setSlot(next.presetMs ? makePresetWindow(next.presetMs) : next)} />
        <button className="control failure-refresh" aria-label="Refresh recovered queries" onClick={refresh}><Icon name="refresh" size={15} /></button>
        <Copy text={location.origin + path} label="Copy link" />
      </div>
    </div>
    <Views view="recovered" slot={slot} filters={params} />
    <div className="failure-filters">
      {(["q", "user", "app"] as const).map(k => <label className="sql-search" key={k}>
        <Icon name={k === "q" ? "search" : k === "app" ? "engines" : "users"} />
        <SearchInput type="search" value={filters[k]} onCommit={v => setFilters(prev => ({ ...prev, [k]: v }))} remote
          aria-label={k === "q" ? "SQL" : k === "app" ? "Engine" : "User"}
          placeholder={k === "q" ? "Search SQL or table" : k === "app" ? "All engines" : "All users"} />
      </label>)}
      {filters.fp && <button className="control" onClick={() => setFilters({ ...filters, fp: "" })}>Same template ×</button>}
      {Number(filters.min) > 0 && <button className="control" onClick={() => setFilters({ ...filters, min: "" })}>At least {ms(Number(filters.min))} ×</button>}
      {Object.values(filters).some(Boolean) && <button className="reset" onClick={() => setFilters({ q: "", user: "", app: "", min: "", fp: "" })}>Clear filters</button>}
    </div>
    {error && <div><ErrorNote error={error} /><button className="control" onClick={refresh}>Retry</button></div>}
    {!error && !data && <div className="card p-8 text-center text-mist" role="status">Searching recovered queries…</div>}
    {data?.recovered.partial && <ErrorNote error="Some index files could not be read. Counts may be incomplete." />}
    {data && <section className="card recovery-list">
      <div className="failure-metrics">
        <Metric icon="check" label="Recovered queries" value={count(data.matched)} />
        <Metric icon="alert" label="Failed task attempts" value={count(data.recovered.failedTasks)} />
        <Metric icon="users" label="Affected users" value={count(data.recovered.users)} />
        <Metric icon="engines" label="Affected engines" value={count(data.recovered.engines)} />
      </div>
      <div className="failure-bar">
        <div className="mr-auto">
          <h2>Successful queries with task failures</h2>
          <p className="text-xs text-mist mt-1">Trace the Spark events to check which partitions succeeded on a later attempt.</p>
        </div>
        <select className="control" aria-label="Sort recovered queries" value={sort} onChange={e => setSort(e.target.value)}>
          <option value="failedTasks">Most failed attempts</option><option value="start">Most recent</option>
          <option value="duration">Longest duration</option>
        </select>
      </div>
      {data.matched ? <>
        <div className="recovery-row failure-columns"><span>Statement &amp; engine</span><span>User</span><span>Failed / total tasks</span><span>Duration</span><span>Submitted</span></div>
        {data.hits.map(r => <div key={statementPath(r)} className="recovery-row">
          <div className="min-w-0">
            <Link to={`/queries/${statementPath(r)}`} className="code block truncate hover:underline" title={r.sqlHead}>{r.sqlHead}</Link>
            <span className="text-xs text-mist block truncate mt-1">{r.appId} · {r.key}</span>
          </div>
          <span className="truncate">{r.user ?? r.sparkUser}</span>
          <span><b className="text-fail">{count(r.failedTasks)}</b> / {count(r.tasks)}</span>
          <span>{ms(r.durationMs)}</span>
          <span>{when(r.submitted)}</span>
          <Link className="control" to={eventPath(r)}>Trace events <Icon name="arrow" size={14} /></Link>
        </div>)}
        <footer className="result-footer">
          <span>{count(data.hits.length)} of {count(data.matched)} queries · {Math.ceil(data.elapsedMs)} ms</span>
          <label>Load <select value={limit} onChange={e => setLimit(Number(e.target.value))}>{[50, 100, 200].map(n => <option key={n}>{n}</option>)}</select></label>
        </footer>
      </> : <div className="failure-empty"><Icon name="check" size={24} /><p>No matching successful queries with failed tasks in this window.</p></div>}
    </section>}
  </div>;
}
