import { useEffect, useState } from "react";
import { api, appBase } from "../api";
import { useLoad } from "../hooks";
import { Icon } from "../components/Icon";
import { TimeWindowPicker, initWindow, makePresetWindow, type TimeWindow } from "../components/TimeWindowPicker";
import { ErrorNote, Link } from "../components/ui";
import { count, errorParts, ms, when } from "../format";
import { call, engineEvents, statementPath } from "../queries";
import { navigate, withBase } from "../router";
import { Copy, Metric, Views } from "./FailureTools";
import "./failures.css";
import "./spark-events.css";

interface Attempt {
  task: number; attempt: number; stageAttempt: number; executor: string; at: number;
  durationMs: number | null; shuffleSource: string | null;
}
interface Partition {
  execution: number | null; job: number | null; stage: number; partition: number;
  first: number; failures: number; last: Attempt; recovered: Attempt | null;
  host: string; message: string; prior: Attempt[];
}
interface Executor {
  failures: number; fetches: number; removed: number | null; reason: string | null;
}
interface Report {
  failedTasks: number; failedStages: number; failedJobs: number; shuffleFetches: number;
  partitions: Partition[]; executors: Record<string, Executor>;
  incidents: { job: number | null; execution: number | null; stage: number | null; stageAttempt: number | null; at: number; message: string }[];
  limited: boolean; skippedLines: number;
}

const clock = new Intl.DateTimeFormat(undefined, {
  hour: "2-digit", minute: "2-digit", second: "2-digit", fractionalSecondDigits: 3, hourCycle: "h23",
}).format;

function ChooseEngine() {
  const [id, setId] = useState("");
  const [attempt, setAttempt] = useState("");
  const runs = useLoad(() => api.runs("", "", null, null, 30), []);
  const matches = runs.data?.filter(r => [r.name, r.id, r.user].some(v => v.toLowerCase().includes(id.toLowerCase())));
  return <section className="card choose-engine">
    <div className="failure-bar">
      <div className="mr-auto"><h2>Inspect one engine</h2>
        <p className="text-mist mt-1">Choose a recent attempt or enter an engine ID. Ember reads the Spark event log when you open it.</p>
      </div>
      <Link to="/engines" className="control">Browse engines <Icon name="arrow" size={14} /></Link>
    </div>
    <form className="failure-filters px-5 pb-4" onSubmit={e => {
      e.preventDefault();
      if (id.trim()) navigate(engineEvents(id.trim(), attempt.trim() || null, Date.now()));
    }}>
      <label className="sql-search"><Icon name="search" /><input type="search" value={id} onChange={e => setId(e.target.value)} aria-label="Engine ID" placeholder="Filter recent engines or enter an exact ID" /></label>
      <label className="sql-search"><input value={attempt} onChange={e => setAttempt(e.target.value)} aria-label="Attempt ID" placeholder="Attempt ID, if present" /></label>
      <button className="control" disabled={!id.trim()}>Scan last 24h</button>
    </form>
    {runs.error && <ErrorNote error={runs.error} />}
    {runs.loading && <p className="p-5">Finding recent attempts…</p>}
    {matches?.map(r => <Link key={appBase(r.id, r.attemptId)} className="engine-option"
      to={engineEvents(r.id, r.attemptId, r.completed && r.endTime > 0 ? r.endTime : r.incomplete ? r.lastUpdated : Date.now())}>
      <Icon name="engines" />
      <span className="min-w-0"><strong>{r.name}</strong><small>{r.id}{r.attemptId && ` · attempt ${r.attemptId}`} · {r.user}</small></span>
      <span className="text-mist text-xs ml-auto">{when(r.startTime)}</span>
      <span>{r.failedTasks != null ? count(r.failedTasks) + " failed tasks" : "Unindexed"}</span><Icon name="chevron" size={15} />
    </Link>)}
    {matches?.length === 0 && <p className="p-5 text-mist">No matches in the 30 most recent attempts. You can still scan an exact engine ID.</p>}
  </section>;
}

function memoryClue(reason?: string | null) {
  if (!reason) return "";
  if (/outofmemory|oomkilled|out of memory|exceeding memory limits|java heap space/i.test(reason)) return "Memory error recorded";
  if (/\b(?:exit(?:ed)?(?: with)?(?: code| status)?[\s:=]+137|sigkill)\b/i.test(reason)) return "Possible memory pressure";
  return "";
}

function executorIds(p: Partition) {
  return [...p.prior, p.last].flatMap(a => a.shuffleSource ? [a.executor, a.shuffleSource] : [a.executor]);
}

function AttemptHistory({ row }: { row: Partition }) {
  if (!row.prior.length) return null;
  const attempts = [...row.prior, row.last];
  const executors = new Set(attempts.map(a => a.executor)).size;
  return <details className="attempt-history">
    <summary>{attempts.length < row.failures ? "Last " : ""}{attempts.length} failures across {executors} {executors === 1 ? "executor" : "executors"}</summary>
    {attempts.map(a => <div key={a.task}>
      <small>{clock(a.at)}</small>
      <span>Task {a.task} · Attempt {a.attempt} · Executor {a.executor}{a.shuffleSource && ` · Shuffle source ${a.shuffleSource}`}</span>
      {a.durationMs != null && <span className="ml-auto">{ms(a.durationMs)}</span>}
    </div>)}
  </details>;
}

function PartitionDetail({ row, data, url, app }: { row: Partition; data: Report; url: string; app: string }) {
  const ex = data.executors[row.last.executor];
  const source = row.last.shuffleSource && data.executors[row.last.shuffleSource];
  const path = [row.execution != null && `SQL ${row.execution}`, row.job != null && `Job ${row.job}`,
    `Stage ${row.stage}.${row.last.stageAttempt}`, `Partition ${row.partition}`].filter((s): s is string => Boolean(s));
  const copied = [path.join(" → "), `${row.failures} failed attempts · Spark event log`,
    ...[...row.prior, row.last].map(a => `${new Date(a.at).toISOString()} · Task ${a.task} on executor ${a.executor}${a.shuffleSource ? " · Shuffle source " + a.shuffleSource : ""}`),
    row.message, ex?.reason && `Executor ${row.last.executor} removed · ${ex.reason}`,
    row.recovered && `Recovered on executor ${row.recovered.executor} at ${new Date(row.recovered.at).toISOString()}`, url,
  ].filter(Boolean).join("\n");
  const taskClue = memoryClue(row.message);
  const clue = taskClue || memoryClue(ex?.reason);
  return <article className="partition-detail">
    <div className="flex items-center justify-between gap-2 flex-wrap">
      <h2>Partition {row.partition}</h2>
      <Copy label="Copy evidence" text={copied} />
    </div>
    <div className="trace-chain">{path.map((s, i) => <span key={s}>{i > 0 && <Icon name="chevron" size={13} />}<b>{s}</b></span>)}</div>
    <div className="event-step failed">
      <h3>{count(row.failures)} failed {row.failures === 1 ? "attempt" : "attempts"}</h3>
      <small>{clock(row.first)}{row.failures > 1 && " – " + clock(row.last.at)}</small>
      <p>Last failure · Task {row.last.task} · Attempt {row.last.attempt} · Executor {row.last.executor} {row.host && `on ${row.host}`}</p>
      <pre>{row.message.trim()}</pre>
      <AttemptHistory key={row.last.task} row={row} />
      {row.last.shuffleSource && <p>Shuffle source · Executor {row.last.shuffleSource}{source && source.reason && ` · ${source.reason}`}</p>}
    </div>
    {ex?.removed != null && <div className="event-step">
      <h3>Executor {row.last.executor} removed</h3><small>{clock(ex.removed)}</small>
      <p>{ex.reason || "No removal reason recorded"}</p>
    </div>}
    {row.recovered ? <div className="event-step recovered">
      <h3>Retry succeeded</h3><small>{clock(row.recovered.at)}</small>
      <p>Stage {row.stage}.{row.recovered.stageAttempt} · Task {row.recovered.task} · Executor {row.recovered.executor}</p>
    </div> : <div className="event-step"><h3>No successful retry observed</h3><p>Only attempts finishing inside this window are included.</p></div>}
    <div className="failure-advice">
      <h3><Icon name="target" size={16} />{clue || "What to check"}</h3>
      <p>{clue === "Possible memory pressure" ? "A forced kill can also mean preemption or an external stop. Check the cluster manager before treating this as an out-of-memory failure." :
        taskClue ? "Compare partition sizes, spill and peak memory in this stage. Check whether failures follow one partition across executors." :
        row.last.shuffleSource ? "Compare fetch failures across readers. Multiple readers failing on the same source can indicate lost shuffle data." :
        clue ? "This executor reported a memory error. Check the removal time against the failed attempt before assigning a cause." :
        "Check whether the same executor appears on other failed partitions. Repeated failures on different hosts can point to the input data."}</p>
    </div>
    <div className="flex gap-2 flex-wrap">
      <a className="control" href={withBase(`/classic/history/${app}/stages/stage/?id=${row.stage}&attempt=${row.last.stageAttempt}`)}>Stage details <Icon name="arrow" size={14} /></a>
      <Link className="control" to={`/history/${app}/executors/`}>Executors <Icon name="arrow" size={14} /></Link>
    </div>
  </article>;
}

function Evidence({ data, app, query }: { data: Report; app: string; query: URLSearchParams }) {
  const [filter, setFilter] = useState("all");
  const [term, setTerm] = useState("");
  const [selected, setSelected] = useState(query.get("partition") ?? "");
  const [view, setView] = useState(() => {
    const tab = query.get("tab");
    if (tab === "tasks" || tab === "jobs" || tab === "executors") return tab;
    return data.partitions.length ? "tasks" : data.incidents.length ? "jobs" : "executors";
  });
  const partitionKey = (r: Partition) => r.stage + "." + r.partition;
  const needle = term.trim().toLowerCase();
  const rows = data.partitions.filter(r =>
    (filter === "all" || (filter === "repeat" && r.failures > 1) || (filter === "recovered" && r.recovered) || (filter === "open" && !r.recovered))
    && (needle.startsWith("executor=") ? executorIds(r).some(id => id.toLowerCase() === needle.slice(9)) :
      !needle || [r.stage, r.partition, r.job, r.execution, r.host, r.message, ...executorIds(r)].join(" ").toLowerCase().includes(needle)))
    .sort((a, b) => b.failures - a.failures || b.last.at - a.last.at);
  const row = rows.find(r => partitionKey(r) === selected) ?? rows[0];
  const executors = Object.entries(data.executors).sort(([, a], [, b]) => b.fetches - a.fetches || b.failures - a.failures);
  const linked = new Set(data.partitions.flatMap(executorIds));
  const persisted = new URLSearchParams(query);
  persisted.set("tab", view);
  if (row && view === "tasks") persisted.set("partition", partitionKey(row));
  else persisted.delete("partition");
  const path = withBase("/failures/events?" + persisted);
  useEffect(() => { history.replaceState(null, "", path); }, [path]);
  const tabs = [["tasks", "Partitions", data.partitions.length], ["executors", "Executors", executors.length], ["jobs", "Jobs & stages", data.incidents.length]] as const;
  return <>
    <section className="card failure-metrics">
      <Metric icon="alert" label="Failed task attempts" value={count(data.failedTasks)} />
      <Metric icon="compare" label="Shuffle fetch failures" value={count(data.shuffleFetches)} />
      <Metric icon="density" label="Failed stage attempts" value={count(data.failedStages)} />
      <Metric icon="queries" label="Job errors" value={count(data.failedJobs)} />
    </section>
    {(data.limited || data.skippedLines > 0) && <div role="status" className="event-warning">
      {data.limited && "Some event details or links reached their display limits. Narrow the window to inspect more. "}
      {data.skippedLines > 0 && `${count(data.skippedLines)} oversized or unreadable records skipped. Results may be incomplete.`}
    </div>}
    {data.partitions.length || data.incidents.length || executors.length ? <section className="card event-evidence">
      <div className="result-tabs">
        {tabs.map(([id, label, n]) => <button key={id} aria-pressed={view === id} onClick={() => setView(id)}>{label}<span className="tab-count">{n}</span></button>)}
      </div>
      {view === "tasks" && !data.partitions.length && <p className="p-5 text-mist">No failed task attempts in this window.</p>}
      {view === "tasks" && data.partitions.length > 0 && <div className="partition-split">
        <div className="partition-list">
          <div className="failure-filters">
            <label className="sql-search"><Icon name="search" /><input type="search" value={term} onChange={e => setTerm(e.target.value)} aria-label="Filter partitions" placeholder="Stage, error or executor" /></label>
            <select className="control" aria-label="Retry outcome" value={filter} onChange={e => setFilter(e.target.value)}>
              <option value="all">All partitions</option><option value="repeat">Repeated failures</option>
              <option value="recovered">Recovered</option><option value="open">No recovery seen</option>
            </select>
          </div>
          <div className="partition-scroll">
            {rows.map(r => <button key={partitionKey(r)} aria-pressed={row === r} onClick={() => setSelected(partitionKey(r))}>
              <span className="flex items-center gap-2 flex-wrap"><strong>Stage {r.stage} · Partition {r.partition}</strong>
                {r.recovered && <b className="retry-badge"><Icon name="check" size={13} />Recovered</b>}
                <span className="ml-auto text-xs text-mist">{count(r.failures)} failed</span>
              </span>
              <small className="truncate">{errorParts(r.message).summary}</small>
            </button>)}
          </div>
        </div>
        {row ? <PartitionDetail row={row} data={data} app={app} url={location.origin + path} /> : <p className="p-6 text-mist">No matching failed partitions.</p>}
      </div>}
      {view === "executors" && <div className="event-table">
        <p>Fetch failures are grouped by shuffle source. Failed tasks are grouped by the executor that ran them. Select an executor to see its sampled partitions.</p>
        {executors.length > 0 ? <table><thead><tr><th>Executor</th><th>Failed tasks</th><th>Fetch failures as source</th><th>Removal evidence</th></tr></thead>
          <tbody>{executors.map(([id, ex]) => <tr key={id}>
            <td>{linked.has(id) ? <button className="executor-filter" aria-label={`Show partitions for executor ${id}`}
              onClick={() => { setFilter("all"); setTerm("executor=" + id); setSelected(""); setView("tasks"); }}>
              {id}<Icon name="arrow" size={13} />
            </button> : <strong>{id}</strong>}</td><td>{count(ex.failures)}</td><td><strong>{count(ex.fetches)}</strong></td>
            <td>{ex.removed != null ? <><small>{clock(ex.removed)} {memoryClue(ex.reason)}</small>{ex.reason || "Reason not recorded"}</> : "No removal observed"}</td>
          </tr>)}</tbody></table> : <p>No related executors in this window.</p>}
      </div>}
      {view === "jobs" && <div className="event-table">
        {data.incidents.length ? data.incidents.map((item, i) => <div className="event-incident" key={i}>
          <small>{clock(item.at)}</small>
          <h3>{[item.execution != null && `SQL ${item.execution}`, item.job != null && `Job ${item.job}`, item.stage != null && `Stage ${item.stage}.${item.stageAttempt}`].filter(Boolean).join(" → ")}</h3>
          <pre>{item.message}</pre>
        </div>) : <p>No job or stage failures in this window.</p>}
      </div>}
    </section> : <div className="card failure-empty"><Icon name="search" size={24} /><h2>No matching Spark events</h2>
      <p>Early SQL errors may have no tasks. Check the query profile or try a wider window.</p></div>}
  </>;
}

export default function SparkEvents({ search }: { search: string }) {
  const params = new URLSearchParams(search);
  const app = params.get("app") ?? "";
  const statement = params.get("statement");
  const attempt = params.get("attempt");
  const [slot, setSlot] = useState<TimeWindow>(() => initWindow(params));
  const [draft, setDraft] = useState(slot);
  const [data, setData] = useState<Report | null>(null);
  const [error, setError] = useState("");
  const query = new URLSearchParams({ app, from: String(slot.from), to: String(slot.to) });
  if (attempt) query.set("attempt", attempt);
  if (statement) {
    query.set("statement", statement);
    query.set("executions", params.get("executions") ?? "");
  }
  const endpoint = "/v2/failure-events?" + query;
  const engine = appBase(app, attempt);
  const profile = statement && `/queries/${statementPath({ appId: app, attemptId: attempt, key: statement })}`;
  const run = () => {
    const next = draft.presetMs ? makePresetWindow(draft.presetMs) : { ...draft };
    setSlot(next);
    setDraft(next);
  };
  useEffect(() => {
    if (!app) return;
    const controller = new AbortController();
    setData(null);
    setError("");
    const timer = window.setTimeout(() => {
      call<Report>(endpoint, controller.signal).then(r => { if (!controller.signal.aborted) setData(r); })
        .catch(e => { if (!controller.signal.aborted) setError(e.message); });
    }, 50);
    return () => { window.clearTimeout(timer); controller.abort(); };
  }, [endpoint, slot, app]);
  const all = new URLSearchParams(query);
  all.delete("statement");
  all.delete("executions");
  for (const key of ["partition", "tab"]) if (params.has(key)) query.set(key, params.get(key)!);
  return <div className="failures">
    <div className="activity-bar failure-heading">
      <h1>Failure explorer</h1>
      {app && <div className="flex items-center gap-2 flex-wrap">
        <TimeWindowPicker value={draft} onChange={setDraft} />
        <button className="control failure-primary" disabled={!data && !error} onClick={run}>Scan window</button>
      </div>}
    </div>
    <Views view="events" slot={slot} />
    {!app ? <ChooseEngine /> : <>
      <div className="trace-context">
        <Link to={`/history/${engine}/`} className="hover:underline">{app}{attempt && ` · attempt ${attempt}`}</Link>
        {profile && <><Icon name="chevron" size={14} /><Link className="hover:underline" to={profile}>{statement}</Link></>}
        <span className="ml-auto text-xs text-mist">Spark event log only</span>
        {profile && <Link className="control" to={`/failures/events?${all}`}>Whole engine</Link>}
        <Link className="control" to="/failures/events">Change engine</Link>
      </div>
      {draft !== slot && <p className="text-xs text-mist">Select Scan window to apply the new range. Results below still use the previous window.</p>}
      {error && <ErrorNote error={error} />}
      {!data && !error && <p role="status" className="card p-8 text-center text-mist">Reading Spark events from one engine. Large logs can take a while…</p>}
      {data && <Evidence data={data} app={engine} query={query} />}
    </>}
  </div>;
}
