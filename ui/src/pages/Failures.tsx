import { useEffect, useRef, useState } from "react";
import { comparisonPath } from "../comparison";
import { Copy, Metric, Views } from "./FailureTools";
import { Icon } from "../components/Icon";
import { SearchInput } from "../components/SearchInput";
import { MAX_WINDOW_MS, TimeWindowPicker, initWindow, makePresetWindow, type TimeWindow } from "../components/TimeWindowPicker";
import { ErrorNote, Link } from "../components/ui";
import { SqlHighlight } from "../components/SqlHighlight";
import { count, errorParts, ms, pct } from "../format";
import { eventPath, searchFailures, searchQueries, statementPath, type FailureSearch, type FailureGroup } from "../queries";
import { navigate, withBase } from "../router";
import "./failures.css";

const checks: Record<string, string> = {
  "Out of memory": "Trace the failed partitions and check for executor removals. Compare peak task input and spill across partitions before increasing memory.",
  "Access denied": "Verify the effective user and the grants on the referenced catalog, table or storage path. Check whether the session credentials expired.",
  "Table or view not found": "Check the current catalog and schema. Confirm the upstream job published the table and any temporary view exists in this session.",
  "Unresolved column": "Compare the projected columns with the current schema. Look for renamed fields, ambiguous joins and missing aliases.",
  "SQL syntax": "Inspect the token at the reported line and position in the submitted SQL. Check template expansion, quoting and the Spark SQL dialect.",
  "Type mismatch": "Compare input types with the target schema. Check recent schema changes and sample values that fail casts.",
  "Arithmetic error": "Check for zero divisors and overflow. Verify decimal precision and whether the query should handle invalid values explicitly.",
  "Missing file or path": "Check the exact storage path and partition. Look for concurrent overwrites, cleanup jobs or stale table metadata.",
  "Disk full": "Check free space on executor local disks. Compare shuffle spill across tasks and look for skewed partitions.",
  "Shuffle fetch": "Trace the shuffle sources. Look for multiple failed reads from the same executor, then check its removal time and the upstream stage.",
  "Timeout": "Identify the operation that timed out. Compare its duration with a successful run and check for blocked I/O or an overloaded dependency.",
  "Network connection": "Check the target host and port from the affected engine. Review DNS, network policy and service health at the failure time.",
  "Executor lost": "Look up the executor exit code in the cluster manager. Check preemption, memory limits and long GC pauses.",
  "Python worker": "Find the Python traceback in executor logs. Verify package versions and reproduce the failing UDF with the same input.",
  "Serialization": "Check the closure for captured clients or non-serializable objects. Verify the serializer and dependency versions on executors.",
  "Write conflict": "Check overlapping writers and the table commit history. Confirm the write is safe to retry before rerunning.",
  "SQL analysis": "Check function resolution, aliases and the catalog schema used at analysis time.",
  "Stage aborted": "Trace the failed stage. Look for repeated failures on one partition and check whether an executor disappeared around the same time.",
  "No recorded error": "Trace related job and stage failures. If Spark recorded no matching events, use the statement ID and submission time to check external driver logs.",
  "Other errors": "Inspect the innermost exception and compare the same SQL with a successful run. Search the error text to isolate recurring messages.",
};

const colors = ["#e76150", "#e8a03c", "#338eac", "#8a77d1", "#33a58e", "#c86d9b", "#7786a0"];
const time = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", hourCycle: "h23" }).format;
const timestamp = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23" }).format;
type Group = FailureGroup & { name: string; color: string };
const keys = ["q", "error", "app", "user", "reason", "min", "fp"] as const;
type Filters = Record<typeof keys[number], string>;

function params(filters: Filters, slot: TimeWindow, fixed = false) {
  const query = new URLSearchParams();
  if (!fixed && slot.presetMs) query.set("win", String(slot.presetMs));
  else {
    query.set("from", String(slot.from));
    query.set("to", String(slot.to));
  }
  for (const k of keys) if (filters[k] && !(k === "min" && filters.min === "0")) query.set(k, filters[k]);
  return query;
}

function readFilters(query: URLSearchParams) {
  return Object.fromEntries(keys.map(k => [k, query.get(k) ?? ""])) as Filters;
}

function Trend({ data, groups, zoom, select }: {
  data: FailureSearch; groups: Group[]; zoom: (slot: TimeWindow) => void; select: (name: string) => void;
}) {
  const [hover, setHover] = useState<number | null>(null);
  const { failed, binMs } = data.histogram;
  const max = Math.max(...failed, 1);
  const peak = failed.indexOf(max);
  const top = groups.slice(0, 4);
  const start = (i: number) => data.from + i * binMs;
  const end = (i: number) => Math.min(start(i + 1), data.to);
  const label = (i: number) => `${time(start(i))}–${time(end(i))} · ${count(failed[i])} failed`;
  const interval = hover ?? peak;
  const step = Math.max(1, Math.ceil(max / 3));
  return <div className="failure-trend">
    <div className="flex items-center justify-between gap-2 flex-wrap">
      <h2>Failures over time</h2>
      <span className="text-xs text-mist" aria-live="polite">{hover == null ? "Peak" : "Interval"} · <b>{label(interval)}</b></span>
    </div>
    <div className="failure-plot" aria-label="Failures by submission time">
      {[3, 2, 1, 0].map(i => <div key={i} className="failure-gridline" style={{ bottom: i * 100 / 3 + "%" }}><span>{count(step * i)}</span></div>)}
      {failed.map((n, i) => {
        const other = n - top.reduce((sum, g) => sum + g.bins[i], 0);
        const tooltip = [label(i), ...groups.filter(g => g.bins[i]).map(g => g.name + " · " + count(g.bins[i]))].join("\n");
        return <button key={i} title={tooltip} aria-label={`Zoom to ${label(i)}`} disabled={end(i) - start(i) < 60_000 || failed.length === 1}
          onMouseEnter={() => setHover(i)} onMouseLeave={() => setHover(null)} onFocus={() => setHover(i)} onBlur={() => setHover(null)}
          onClick={() => zoom({ from: start(i), to: end(i), presetMs: null })}>
          <span style={{ height: n * 100 / (step * 3) + "%", minHeight: n ? 3 : 0 }}>
            {top.map(g => g.bins[i] > 0 && <i key={g.name} style={{ background: g.color, flex: g.bins[i] }} />)}
            {other > 0 && <i style={{ background: colors[6], flex: other }} />}
          </span>
        </button>;
      })}
    </div>
    <div className="failure-axis">{[0, 1, 2, 3, 4, 5, 6].map(i => <span key={i}>{time(data.from + (data.to - data.from) * i / 6)}</span>)}</div>
    <div className="failure-legend">
      {top.map(g => <button key={g.name} onClick={() => select(g.name)}><i style={{ background: g.color }} />{g.name}</button>)}
      {groups.length > top.length && <span><i style={{ background: colors[6] }} />Remaining reasons</span>}
      {failed.length > 1 && <span className="ml-auto text-mist">Select a bar to zoom</span>}
    </div>
  </div>;
}

function Sparkline({ group }: { group: Group }) {
  const peak = Math.max(...group.bins);
  return <svg viewBox={`0 0 ${group.bins.length * 3} 26`} preserveAspectRatio="none" aria-hidden>
    {group.bins.map((value, i) => {
      const h = value ? Math.max(3, value * 25 / peak) : 1;
      return <rect key={i} x={i * 3} y={26 - h} width="2.3" height={h} rx=".7" fill={value ? group.color : "var(--color-steel-3)"} />;
    })}
  </svg>;
}

function CompareSuccess({ row }: { row: FailureGroup["latest"] }) {
  const [status, setStatus] = useState("");
  const request = useRef<AbortController | null>(null);
  useEffect(() => () => request.current?.abort(), []);
  const compare = async () => {
    const controller = new AbortController();
    request.current = controller;
    setStatus("Searching…");
    try {
      const { hits } = await searchQueries({
        from: row.submitted - MAX_WINDOW_MS, to: row.submitted, state: "FINISHED", fp: row.fingerprint,
        limit: 1, q: "", user: "", minDurationMs: 0, sort: "start",
      }, controller.signal);
      if (controller.signal.aborted) return;
      if (!hits.length) setStatus("No successful run of this SQL template in the preceding 24 hours.");
      else navigate(comparisonPath(statementPath(hits[0]), statementPath(row)));
    } catch (e) {
      if (!controller.signal.aborted) setStatus(e instanceof Error ? e.message : "Could not load the previous run.");
    }
  };
  return <>
    <button className="control" title="Same SQL template across visible engines in the preceding 24 hours" onClick={compare} disabled={status === "Searching…"}>
      <Icon name="compare" size={15} />Compare with last success
    </button>
    {status && <span className="w-full text-xs text-mist" role="status">{status}</span>}
  </>;
}

function Investigation({ group, history, url, close, isolate }: {
  group: Group; history: string; url: string; close: () => void; isolate?: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const el = dialog.current!;
    el.showModal();
    return () => el.close();
  }, []);
  const row = group.latest;
  const report = [group.name + " · " + count(group.count) + " failed queries", new Date(group.first).toISOString() + " – " + new Date(row.submitted).toISOString(),
    "Latest statement · " + row.key, "Engine · " + row.appId, url].join("\n");
  return <dialog className="investigation" ref={dialog} aria-labelledby="reason" onCancel={close}
    onClick={e => { if (e.target === dialog.current) close(); }}>
    <div>
      <div className="flex justify-between items-center"><span className="failure-caption">Failure reason</span>
        {isolate && <button className="control ml-auto" onClick={isolate}>Only this reason</button>}
        <button className="icon-button" aria-label="Close investigation" onClick={close}><Icon name="failed" size={20} /></button>
      </div>
      <h2 id="reason"><i style={{ background: group.color }} />{group.name}</h2>
      <div className="failure-details">
        <div><span>Failed queries</span><strong>{count(group.count)}</strong></div>
        <div><span>First seen</span><strong>{timestamp(group.first)}</strong></div>
        <div><span>Last seen</span><strong>{timestamp(row.submitted)}</strong></div>
      </div>
      <section className="failure-advice">
        <h3><Icon name="target" />What to check</h3>
        <p>{checks[group.name]}</p>
      </section>
      <div className="flex justify-between gap-2 items-center flex-wrap">
        <h3>Latest failure</h3>
        <Link className="control" to={eventPath(row)}><Icon name="activity" size={15} />Trace Spark events</Link>
      </div>
      <p className="text-mist text-xs mt-1">{row.user} · {row.appId} · {row.key}</p>
      <p className="mt-2 text-xs text-mist">{count(row.jobCount)} {row.jobCount === 1 ? "job" : "jobs"} · {count(row.failedTasks)} failed task {row.failedTasks === 1 ? "attempt" : "attempts"} · {row.error ? "Recorded error" : "No recorded cause"}</p>
      <pre>{row.error?.trim() || "No error message was recorded."}</pre>
      <h3>SQL preview</h3>
      <pre className="preview"><SqlHighlight sql={row.sqlHead} /></pre>
      <div className="flex flex-wrap gap-2">
        <Link className="control" to={`/queries/${statementPath(row)}`}>Query profile <Icon name="arrow" size={15} /></Link>
        {row.fingerprint && <Link className="control" to={`/?from=${row.submitted - MAX_WINDOW_MS + 1}&to=${row.submitted + 1}&fp=${encodeURIComponent(row.fingerprint)}`}>Same template · 24h</Link>}
        {row.fingerprint && <CompareSuccess row={row} />}
      </div>
      <footer>
        <Link className="control failure-primary" to={history}>View matching queries <Icon name="arrow" size={16} /></Link>
        <Copy text={report} label="Copy summary" />
      </footer>
    </div>
  </dialog>;
}

export default function FailuresPage({ search }: { search: string }) {
  const init = new URLSearchParams(search);
  const [slot, setSlot] = useState(() => initWindow(init));
  const [previous, setPrevious] = useState<TimeWindow | null>(null);
  const [filters, setFilters] = useState(() => readFilters(init));
  const [selected, setSelected] = useState(init.get("inspect") ?? "");
  const [sort, setSort] = useState("count");
  const [data, setData] = useState<FailureSearch | null>(null);
  const [error, setError] = useState("");
  const [reset, setReset] = useState(0);
  const input = useRef<HTMLInputElement>(null);
  const fixed = params(filters, slot, true);
  const rolling = params(filters, slot);
  if (selected) {
    rolling.set("inspect", selected);
    fixed.set("inspect", selected);
  }
  const url = location.origin + withBase(`/failures?${fixed}`);
  const historyLink = (reason = "") => `/?state=FAILED&${params({ ...filters, reason: reason || filters.reason }, slot, true)}`;
  const filter = (key: keyof Filters, value: string) => {
    setSelected("");
    setFilters(old => ({ ...old, [key]: value }));
  };
  const clear = () => {
    setSelected("");
    setReset(v => v + 1);
    setFilters(readFilters(new URLSearchParams()));
  };
  const changeTime = (value: TimeWindow) => {
    setPrevious(null);
    setSlot(value);
    setSelected("");
  };
  const refresh = () => setSlot(slot.presetMs ? makePresetWindow(slot.presetMs) : { ...slot });
  const query = rolling.toString();
  useEffect(() => {
    history.replaceState(null, "", withBase(`/failures?${query}`));
  }, [query]);
  useEffect(() => {
    const focus = (e: KeyboardEvent) => {
      if (e.key === "/" && !e.ctrlKey && !e.altKey && !e.metaKey && !document.querySelector('dialog[open],[aria-modal="true"]')
        && !(e.target instanceof HTMLInputElement || e.target instanceof HTMLSelectElement)) {
        e.preventDefault();
        input.current?.focus();
      }
    };
    window.addEventListener("keydown", focus);
    return () => window.removeEventListener("keydown", focus);
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    setData(null);
    setError("");
    searchFailures({ ...filters, from: slot.from, to: slot.to, minDurationMs: Number(filters.min), sort: "start", state: "FAILED" }, controller.signal)
      .then(r => { if (!controller.signal.aborted) setData(r); })
      .catch(e => { if (!controller.signal.aborted) setError(e.message); });
    return () => controller.abort();
  }, [filters, slot]);

  const groups = Object.entries(data?.failures.groups ?? {})
    .sort(([, a], [, b]) => b.count - a.count)
    .map(([name, group], i) => ({ ...group, name, color: colors[Math.min(i, colors.length - 1)] }));
  const sorted = [...groups].sort((a, b) => sort === "duration" ? b.durationMs - a.durationMs :
    sort === "recent" ? b.latest.submitted - a.latest.submitted : b.count - a.count);
  const inspect = groups.find(g => g.name === selected);
  const busy = !data && !error;
  const active = keys.some(k => filters[k] && !(k === "min" && filters[k] === "0"));
  const timed = groups.reduce((n, g) => n + g.timed, 0);
  const duration = groups.reduce((n, g) => n + g.durationMs, 0);
  return <div className="failures">
    <div className="activity-bar failure-heading">
      <h1>Failure explorer</h1>
      <div className="flex items-center flex-wrap gap-2">
        {previous && <button className="control" onClick={() => changeTime(previous)}>Undo zoom</button>}
        <TimeWindowPicker value={slot} onChange={next => changeTime(next.presetMs ? makePresetWindow(next.presetMs) : next)} />
        <button className="control failure-refresh" aria-label="Refresh failures" title="Refresh failures" disabled={busy} onClick={refresh}><Icon name="refresh" size={15} /></button>
        <Copy text={url} label="Copy link" />
      </div>
    </div>
    <Views view="failed" slot={slot} filters={fixed} />
    <div className="failure-filters" key={reset}>
      <label className="sql-search"><Icon name="search" size={17} />
        <SearchInput ref={input} type="search" value={filters.error} onCommit={v => filter("error", v)} remote placeholder="Search error messages" aria-label="Search error messages" />
        <kbd>/</kbd>
      </label>
      <label className="sql-search"><Icon name="sql" />
        <SearchInput type="search" value={filters.q} onCommit={v => filter("q", v)} remote placeholder="Search SQL or table" aria-label="Search SQL or table" />
      </label>
      {(["user", "app"] as const).map(k => <label className="sql-search" key={k}>
        <Icon name={k === "user" ? "users" : "engines"} />
        <SearchInput type="search" list={k} value={filters[k]} onCommit={v => filter(k, v)} placeholder={k === "user" ? "All users" : "All engines"}
          aria-label={k === "user" ? "User" : "Engine ID contains"} />
        <datalist id={k}>{data?.facets[k === "user" ? "users" : "engines"].map(([name, n]) => <option key={name} value={name}>{count(n)} failed</option>)}</datalist>
      </label>)}
      {filters.reason && <button className="control" onClick={() => filter("reason", "")}>{filters.reason} ×</button>}
      {filters.fp && <button className="control" onClick={() => filter("fp", "")}>Same template ×</button>}
      {Number(filters.min) > 0 && <button className="control" onClick={() => filter("min", "")}>At least {ms(Number(filters.min))} ×</button>}
      {active && <button className="reset" onClick={clear}>Clear filters</button>}
    </div>
    {error && <div><ErrorNote error={error} /><button className="control" onClick={refresh}>Retry</button></div>}
    {busy && <div className="card p-8 text-center text-mist" role="status">Searching failed queries…</div>}
    {data?.failures.partial && <ErrorNote error="Some index files could not be read. Counts may be incomplete. Refresh to retry." />}
    {data && (data.matched === 0 ? <div className="card failure-empty" role="status">
      <Icon name={active ? "search" : "check"} size={28} />
      <h2>{active ? "No matching failures" : data.inRange ? "No failed queries" : "No indexed queries"}</h2>
      <p>{active ? "Try a different error or remove a filter." : data.inRange ? "No queries submitted in this window were marked failed." : "Try an earlier time window or check the index status."}</p>
      {active && <button className="control" onClick={clear}>Clear filters</button>}
    </div> : <>
      <section className="card">
        <div className="failure-metrics">
          <Metric label="Failed queries" icon="alert" value={count(data.matched)} hint="Indexed SQL statements in FAILED state by submission time" />
          <Metric label="Affected users" icon="users" value={count(data.failures.users)} />
          <Metric label="Affected engines" icon="engines" value={count(data.failures.engines)} />
          <Metric label="Failed query time" icon="running" value={timed ? ms(duration) : "–"} hint={`Sum of durations for ${timed} of ${data.matched} failed queries. Overlapping runs count separately.`} />
        </div>
        <Trend data={data} groups={groups} zoom={next => { setPrevious(slot); setSlot(next); }} select={setSelected} />
      </section>
      <section className="card failure-list">
        <div className="failure-bar">
          <h2>Failure reasons <span className="tab-count">{groups.length}</span></h2>
          <select className="control" aria-label="Sort failure reasons" value={sort} onChange={e => setSort(e.target.value)}>
            <option value="count">Most frequent</option>
            <option value="duration">Most time spent</option>
            <option value="recent">Most recent</option>
          </select>
          <Link className="control" to={historyLink()}>View queries <Icon name="arrow" size={14} /></Link>
        </div>
        <div className="failure-row failure-columns" aria-hidden>
          <span>Reason &amp; latest error</span><span>Failures</span><span>Share</span><span>Activity</span><span>Query time</span><span>Last seen</span>
        </div>
        {sorted.map(g => <button className="failure-row" key={g.name} onClick={() => setSelected(g.name)} aria-label={`Investigate ${g.name}, ${g.count} failures`}>
          <span className="failure-name"><i style={{ background: g.color }} /><strong>{g.name}</strong>
            <small>{g.latest.error ? errorParts(g.latest.error).summary : "No exception text in the query index"}</small>
          </span>
          <strong>{count(g.count)}</strong>
          <span className="failure-share"><span><i style={{ background: g.color, width: pct(g.count / data.matched, 2) }} /></span>{pct(g.count / data.matched, 1)}</span>
          <span><Sparkline group={g} /></span>
          <span title={`Total for ${g.timed} of ${g.count} queries with a duration`}>{g.timed ? ms(g.durationMs) : "–"}</span>
          <span title={timestamp(g.latest.submitted)}>{time(g.latest.submitted)}</span>
          <Icon name="chevron" size={15} />
        </button>)}
        <footer className="result-footer">
          <span>Grouped by error text · {count(data.matched)} failed SQL statements · {Math.ceil(data.elapsedMs)} ms</span>
          <span>Local time</span>
        </footer>
      </section>
      {inspect && <Investigation group={inspect} history={historyLink(inspect.name)} url={url} close={() => setSelected("")} isolate={filters.reason === inspect.name ? undefined : () => filter("reason", inspect.name)} />}
    </>)}
  </div>;
}
