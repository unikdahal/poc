import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { api, appBase, type Diagnostics, type Finding, type PlanGraph, type StreamingQuery, type TimelineData } from "../api";
import { bytes, categoryName, count, heat, ms, pct, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate, withBase } from "../router";
import { BurnStrip } from "../components/BurnStrip";
import { Timeline } from "../components/Timeline";
import { Empty, ErrorNote, Link, Loading, SeverityMark, Stat, Tabs } from "../components/ui";
import { EnvironmentTab, JobsTable, OverviewTab } from "./AppSpark";

// elkjs is large: load the plan view only when a query is opened
const QueryGraph = lazy(() => import("../components/QueryGraph").then((m) => ({ default: m.QueryGraph })));

type Tab = "overview" | "jobs" | "diagnosis" | "queries" | "streaming" | "stages" | "executors" | "environment" | "cost";

// Spark UI tab paths map onto Ember's views so existing links keep working.
const FROM_PATH: Record<string, Tab> = {
  "": "overview",
  overview: "overview",
  diagnosis: "diagnosis",
  jobs: "jobs",
  timeline: "jobs",
  environment: "environment",
  SQL: "queries",
  sql: "queries",
  queries: "queries",
  // Spark's Structured Streaming tab
  StreamingQuery: "streaming",
  streaming: "streaming",
  stages: "stages",
  executors: "executors",
  cost: "cost",
};
const TO_PATH: Record<Tab, string> = {
  overview: "",
  jobs: "jobs",
  diagnosis: "diagnosis",
  queries: "SQL",
  streaming: "StreamingQuery",
  stages: "stages",
  executors: "executors",
  environment: "environment",
  cost: "cost",
};

export function parseAppPath(path: string): { id: string; attempt: string | null; tab: Tab; classic?: string } {
  const segs = path.split("/").filter(Boolean).slice(1).map(decodeURIComponent);
  const id = segs[0];
  let attempt: string | null = null;
  let rest = segs.slice(1);
  if (rest.length && !(rest[0] in FROM_PATH) && rest[0] !== "storage") {
    attempt = rest[0];
    rest = rest.slice(1);
  }
  if (rest[0] === "storage") return { id, attempt, tab: "overview", classic: rest.join("/") };
  return { id, attempt, tab: FROM_PATH[rest[0] ?? ""] ?? "overview" };
}

export function AppPage({ path }: { path: string }) {
  const { id, attempt, tab, classic } = parseAppPath(path);
  useEffect(() => {
    if (classic) window.location.replace(withBase(`/classic/history/${appBase(id, attempt)}/${classic}/`));
  }, [classic, id, attempt]);
  const summary = useLoad(() => api.summary(id, attempt), [id, attempt], undefined);
  const running = summary.data && !summary.data.attempt.completed && !summary.data.incomplete;
  const diag = useLoad(() => api.diagnostics(id, attempt), [id, attempt], running ? 10_000 : undefined);
  const util = useLoad(() => api.utilization(id, attempt), [id, attempt], running ? 10_000 : undefined);
  const [focusStage, setFocusStage] = useState<string | null>(null);
  const [focusQuery, setFocusQuery] = useState<number | null>(null);

  const setTab = (t: Tab) => navigate(`/history/${appBase(id, attempt)}/${TO_PATH[t] ? TO_PATH[t] + "/" : ""}`, true);
  const openStage = (s: string) => {
    setFocusStage(s);
    setTab("stages");
  };
  const openQuery = (q: number) => {
    setFocusQuery(q);
    setTab("queries");
  };

  if (summary.error) return <ErrorNote error={summary.error} />;
  if (!summary.data) return <Loading what="the run (replaying its event log the first time)" />;
  const s = summary.data;
  const d = diag.data;
  const t = d?.totals ?? {};
  const findings = d?.findings ?? [];

  return (
    <div className="max-w-[1400px]">
      <header className="mb-5">
        <div className="text-mist text-[13px] mb-1">
          <Link to="/engines" className="hover:text-ink">
            Engines
          </Link>{" "}
          / {s.id}
          {s.attempt.attempt_id ? ` / attempt ${s.attempt.attempt_id}` : ""}
        </div>
        <div className="flex flex-wrap items-baseline gap-x-4">
          <h1 className="text-[30px] font-semibold tracking-tight leading-tight">{s.name}</h1>
          <span className="text-mist">
            {s.attempt.spark_user}, started {when(s.attempt.start_time)}, Spark {s.attempt.app_spark_version}
            {!s.attempt.completed && !s.incomplete && <span className="ml-2 text-heat-4">still running</span>}
            {s.incomplete && <span className="ml-2 text-mist">ended abruptly: the log has no application end event</span>}
          </span>
        </div>
      </header>

      <section className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-6 mb-5">
        <Stat label="Duration" value={ms(t.duration_ms ?? s.window.end - s.window.start)} />
        <Stat label="Estimated cost" value={usd(d?.cost.total_usd)} hint={d?.cost.assumptions.join("\n")} />
        <Stat
          label={d ? `Idle of ${d.cost.core_hours < 10 ? d.cost.core_hours.toFixed(2) : d.cost.core_hours.toFixed(0)} core-hours` : "Idle core time"}
          value={pct(d?.utilization.idle_fraction)}
        />
        <Stat label={t.failed_tasks ? `Tasks, ${count(t.failed_tasks)} failed` : "Tasks"} value={count(t.tasks)} />
        <Stat label="Input read" value={bytes(t.input_bytes)} />
        <Stat label="Shuffle read" value={bytes(t.shuffle_read_bytes)} />
      </section>

      {util.data && util.data.series.length > 1 && (
        <section className="mb-6" aria-label="Core usage">
          <BurnStrip data={util.data} />
          <div className="flex justify-between text-[12.5px] text-mist mt-1 num">
            <span>start</span>
            <span>Cores in use (coloured) against cores allocated (grey)</span>
            <span>{ms(util.data.summary.app_end_ms - util.data.summary.app_start_ms)}</span>
          </div>
        </section>
      )}

      <Tabs<Tab>
        value={tab}
        onChange={setTab}
        tabs={[
          { id: "overview", label: "Overview" },
          { id: "jobs", label: "Jobs" },
          { id: "stages", label: "Stages", badge: s.counts.stages },
          { id: "queries", label: "SQL", badge: s.counts.sqlExecutions || undefined },
          ...(s.counts.streamingQueries ? [{ id: "streaming" as Tab, label: "Streaming", badge: s.counts.streamingQueries }] : []),
          { id: "executors", label: "Executors", badge: s.counts.executors },
          { id: "environment", label: "Environment" },
          { id: "diagnosis", label: "Diagnosis", badge: findings.length || undefined },
          { id: "cost", label: "Cost" },
        ]}
      />
      <div className="pt-6">
        {tab === "diagnosis" && (diag.error ? <ErrorNote error={diag.error} /> : d ? <DiagnosisTab d={d} onStage={openStage} onQuery={openQuery} /> : <Loading what="diagnosis" />)}
        {tab === "overview" && <OverviewTab id={id} attempt={attempt} onStage={openStage} onJobs={() => setTab("jobs")} />}
        {tab === "jobs" && <JobsTable id={id} attempt={attempt} onStage={openStage} timeline={<TimelineTab id={id} attempt={attempt} onStage={openStage} />} />}
        {tab === "environment" && <EnvironmentTab id={id} attempt={attempt} />}
        {tab === "queries" && <QueriesTab id={id} attempt={attempt} focus={focusQuery} onStage={openStage} />}
        {tab === "streaming" && <StreamingTab id={id} attempt={attempt} running={!!running} />}
        {tab === "stages" && <StagesTab id={id} attempt={attempt} focus={focusStage} />}
        {tab === "executors" && <ExecutorsTab id={id} attempt={attempt} />}
        {tab === "cost" && d && <CostTab d={d} />}
      </div>
    </div>
  );
}

// ------------------------------------------------------------------ diagnosis

function Evidence({ f }: { f: Finding }) {
  const e = f.evidence as Record<string, any>;
  const facts: [string, string][] = [];
  switch (f.category) {
    case "SKEW":
      facts.push(["Median task", ms(e.durationMs?.p50)], ["99th percentile", ms(e.durationMs?.p99)], ["Slowest", ms(e.durationMs?.max)]);
      if (e.shuffleReadBytes?.p99) facts.push(["Shuffle read, median vs p99", `${bytes(e.shuffleReadBytes.p50)} vs ${bytes(e.shuffleReadBytes.p99)}`]);
      break;
    case "SPILL":
      facts.push(["Spilled to disk", bytes(e.diskBytesSpilled)], ["Spilled from memory", bytes(e.memoryBytesSpilled)], ["Peak execution memory, one task", bytes(e.peakExecutionMemoryMaxTask)], ["Shuffle read", bytes(e.shuffleReadBytes)]);
      break;
    case "GC":
      facts.push(["GC time", ms(e.gcTimeMs)], ["Task run time", ms(e.executorRunTimeMs)], ["Share in GC", pct(e.gcFraction)]);
      break;
    case "OOM":
      facts.push(["Executors lost", String(e.executors?.length ?? 0)], ["Tasks lost with them", String(e.tasksLostWithExecutors ?? 0)]);
      break;
    case "SMALL_FILES":
      facts.push(["Files read", count(e.filesRead)], ["Average file", bytes(e.avgFileBytes)], ["Total read", bytes(e.bytesRead)]);
      break;
    case "IDLE":
      facts.push(["Core-hours allocated", Number(e.allocatedCoreHours).toFixed(2)], ["Core-hours busy", Number(e.busyCoreHours).toFixed(2)], ["Idle cost", usd(e.wastedUsdEstimate)]);
      break;
    case "BROADCAST":
      facts.push(["Join input sizes", (e.sideShuffleBytes as number[]).map((b) => (b >= 0 ? bytes(b) : "?")).join(" and ")]);
      break;
    case "STREAMING":
      facts.push(["Rows in, per second", count(Math.round(e.inputRowsPerSecond))], ["Rows processed, per second", count(Math.round(e.processedRowsPerSecond))], ["Batches compared", String(e.batches)]);
      if (e.maxOffsetsBehindLatest != null) facts.push(["Offsets behind (max)", count(e.maxOffsetsBehindLatest)]);
      break;
  }
  return (
    <dl className="grid grid-cols-2 lg:grid-cols-4 gap-x-6 gap-y-1 my-3">
      {facts.map(([k, v]) => (
        <div key={k}>
          <dt className="text-mist text-[12.5px]">{k}</dt>
          <dd className="num">{v}</dd>
        </div>
      ))}
    </dl>
  );
}

function DiagnosisTab({ d, onStage, onQuery }: { d: Diagnostics; onStage: (s: string) => void; onQuery: (q: number) => void }) {
  const tables = d.tables.filter((t) => t.read.length || t.written.length);
  const read = [...new Set(tables.flatMap((t) => t.read))];
  const written = [...new Set(tables.flatMap((t) => t.written))];
  return (
    <div className="grid lg:grid-cols-[minmax(0,1fr)_320px] gap-10">
      <div>
        {d.findings.length === 0 ? (
          <Empty title="Nothing stands out">
            None of the checks fired: no skewed stages, disk spill over 100 MiB, heavy GC, lost executors, small-file scans, idle cores or missed
            broadcast joins.
          </Empty>
        ) : (
          <ol className="space-y-7">
            {d.findings.map((f) => (
              <li key={f.id} className="pl-4 border-l-2" style={{ borderColor: f.severity === "CRITICAL" ? "#ea7426" : f.severity === "WARN" ? "#a8326a" : "#79a8d9" }}>
                <div className="text-[12.5px] text-mist mb-0.5 flex gap-3">
                  <SeverityMark severity={f.severity} label />
                  <span>{categoryName[f.category]}</span>
                  {f.estimated_savings_pct != null && f.estimated_savings_pct >= 1 && <span className="num">up to {f.estimated_savings_pct.toFixed(0)}% saving</span>}
                </div>
                <h3 className="text-[16px] font-medium leading-snug">{f.title}</h3>
                <Evidence f={f} />
                <p className="max-w-[72ch] text-ink/90">{f.recommendation}</p>
                <div className="mt-2 flex gap-4 text-[13px]">
                  {f.stage_id != null && (
                    <button className="text-cool hover:underline" onClick={() => onStage(`${f.stage_id}.${f.stage_attempt_id ?? 0}`)}>
                      Open stage {f.stage_id}
                    </button>
                  )}
                  {f.sql_execution_id != null && (
                    <button className="text-cool hover:underline" onClick={() => onQuery(f.sql_execution_id!)}>
                      Open query {f.sql_execution_id}
                    </button>
                  )}
                  <details className="text-mist">
                    <summary className="cursor-pointer hover:text-ink">Raw evidence</summary>
                    <pre className="code whitespace-pre-wrap mt-2 max-h-72 overflow-auto">{JSON.stringify(f.evidence, null, 2)}</pre>
                  </details>
                </div>
              </li>
            ))}
          </ol>
        )}
        <p className="text-[12.5px] text-mist mt-10 max-w-[72ch]">{d.notes.join(" ")}</p>
      </div>
      <aside className="space-y-8 text-[13.5px]">
        {d.previousRun && (
          <section>
            <h2 className="font-medium mb-2">Since the previous run</h2>
            <p className="text-mist mb-2">
              Compared with{" "}
              <Link to={`/compare?base=${encodeURIComponent(d.previousRun.appId)}&target=${encodeURIComponent(d.appId)}`} className="text-cool hover:underline">
                {d.previousRun.appId}
              </Link>
            </p>
            {d.previousRun.metricDeltas
              .filter((m) => ["duration_ms", "cost_usd", "input_bytes", "spill_bytes"].includes(m.metric) && m.delta_pct != null && Math.abs(m.delta_pct) >= 5)
              .map((m) => (
                <div key={m.metric} className="num">
                  {m.metric.replace(/_(ms|usd|bytes)$/, "").replace("_", " ")}{" "}
                  <span style={{ color: m.delta > 0 ? "#ea7426" : "#6fbf8e" }}>
                    {m.delta > 0 ? "+" : ""}
                    {m.delta_pct!.toFixed(0)}%
                  </span>
                </div>
              ))}
            {d.previousRun.configChanges.length > 0 ? (
              <ul className="mt-2 space-y-1">
                {d.previousRun.configChanges.slice(0, 12).map((c) => (
                  <li key={c.key} className="code break-all">
                    {c.key}: <span className="text-mist">{c.base ?? "unset"}</span> to {c.target ?? "unset"}
                  </li>
                ))}
              </ul>
            ) : (
              <p className="text-mist">No configuration changes.</p>
            )}
          </section>
        )}
        {(read.length > 0 || written.length > 0) && (
          <section>
            <h2 className="font-medium mb-2">Tables</h2>
            {read.length > 0 && (
              <div className="mb-2">
                <div className="text-mist">Read</div>
                {read.map((t) => (
                  <Link key={t} to={`/tables/${encodeURIComponent(t)}`} className="block code break-all hover:text-cool">
                    {t}
                  </Link>
                ))}
              </div>
            )}
            {written.length > 0 && (
              <div>
                <div className="text-mist">Written</div>
                {written.map((t) => (
                  <Link key={t} to={`/tables/${encodeURIComponent(t)}`} className="block code break-all hover:text-cool">
                    {t}
                  </Link>
                ))}
              </div>
            )}
          </section>
        )}
        {d.utilization.driver_gaps.length > 0 && d.utilization.driver_gaps[0][1] - d.utilization.driver_gaps[0][0] > 5000 && (
          <section>
            <h2 className="font-medium mb-2">Longest stretches with no job running</h2>
            <ul className="num text-mist">
              {d.utilization.driver_gaps.slice(0, 3).map(([a, b]) => (
                <li key={a}>
                  {ms(b - a)} starting {ms(a - d.utilization.app_start_ms)} in
                </li>
              ))}
            </ul>
          </section>
        )}
      </aside>
    </div>
  );
}

// ------------------------------------------------------------------ timeline

function TimelineTab({ id, attempt, onStage }: { id: string; attempt: string | null; onStage: (s: string) => void }) {
  const tl = useLoad<TimelineData>(() => api.timeline(id, attempt), [id, attempt]);
  if (tl.error) return <ErrorNote error={tl.error} />;
  if (!tl.data) return <Loading what="tasks" />;
  if (tl.data.n === 0) return <Empty title="No tasks recorded">This run has not launched any tasks yet.</Empty>;
  return <Timeline data={tl.data} onTask={(s) => onStage(`${s.stageId}.${s.attemptId}`)} />;
}

// ------------------------------------------------------------------- queries

interface SqlRow {
  id: number;
  status: string;
  description: string;
  submissionTime: string;
  duration: number;
}

function QueriesTab({ id, attempt, focus, onStage }: { id: string; attempt: string | null; focus: number | null; onStage: (s: string) => void }) {
  const list = useLoad(() => api.v1<SqlRow[]>(`applications/${appBase(id, attempt)}/sql?details=false&length=100000`), [id, attempt]);
  const [sel, setSel] = useState<number | null>(focus);
  useEffect(() => {
    if (sel == null && list.data?.length) {
      // default to the slowest query
      setSel([...list.data].sort((a, b) => b.duration - a.duration)[0].id);
    }
  }, [list.data, sel]);
  const graph = useLoad<PlanGraph | null>(() => (sel == null ? Promise.resolve(null) : api.plan(id, attempt, sel)), [id, attempt, sel]);
  if (list.error) return <ErrorNote error={list.error} />;
  if (!list.data) return <Loading what="queries" />;
  if (list.data.length === 0) return <Empty title="No SQL queries">This run used RDDs or DataFrame actions without SQL executions.</Empty>;
  const maxDur = Math.max(1, ...list.data.map((q) => q.duration));
  return (
    <div className="grid grid-cols-[300px_minmax(0,1fr)] gap-6">
      <ul className="max-h-[78vh] overflow-auto pr-2 space-y-0.5" aria-label="Queries">
        {[...list.data].reverse().map((q) => (
          <li key={q.id}>
            <button
              onClick={() => setSel(q.id)}
              aria-current={sel === q.id}
              className={`w-full text-left px-3 py-2 rounded-md ${sel === q.id ? "bg-steel-2" : "hover:bg-steel-1"}`}
            >
              <div className="flex justify-between gap-2 num text-[13px]">
                <span className="text-mist">Query {q.id}</span>
                <span>{ms(q.duration)}</span>
              </div>
              <div className="truncate text-[13px]">{q.description}</div>
              <div className="h-1 mt-1.5 rounded-sm bg-steel-2">
                <div className="h-1 rounded-sm" style={{ width: `${(q.duration / maxDur) * 100}%`, background: heat(0.3 + 0.7 * (q.duration / maxDur)) }} />
              </div>
            </button>
          </li>
        ))}
      </ul>
      <div className="min-w-0">
        {graph.error && <ErrorNote error={graph.error} />}
        {graph.data ? (
          <>
            <div className="mb-3">
              <h2 className="text-[17px] font-medium">Query {graph.data.executionId}</h2>
              <p className="text-mist truncate">{graph.data.description}</p>
              {graph.data.joins.length > 0 && <p className="text-mist text-[13px]">Joins: {graph.data.joins.join(", ")}</p>}
            </div>
            <Suspense fallback={<Loading what="the plan view" />}>
              <QueryGraph graph={graph.data} onStage={onStage} />
            </Suspense>
          </>
        ) : (
          sel != null && <Loading what="the plan" />
        )}
      </div>
    </div>
  );
}

// -------------------------------------------------------------------- stages

interface StageRow {
  stageId: number;
  attemptId: number;
  name: string;
  status: string;
  numTasks: number;
  numFailedTasks: number;
  firstTaskLaunchedTime?: string;
  completionTime?: string;
  executorRunTime: number;
  inputBytes: number;
  shuffleReadBytes: number;
  shuffleWriteBytes: number;
  diskBytesSpilled: number;
  jvmGcTime: number;
}

const parseSparkDate = (s?: string) => (s ? Date.parse(s.replace("GMT", "Z")) : NaN);

function StagesTab({ id, attempt, focus }: { id: string; attempt: string | null; focus: string | null }) {
  const st = useLoad(() => api.v1<StageRow[]>(`applications/${appBase(id, attempt)}/stages`), [id, attempt]);
  const [open, setOpen] = useState<string | null>(focus);
  useEffect(() => {
    if (focus) {
      setOpen(focus);
      setTimeout(() => document.getElementById(`stage-${focus}`)?.scrollIntoView({ block: "center" }), 50);
    }
  }, [focus, st.data]);
  const rows = useMemo(
    () =>
      (st.data ?? []).map((s) => ({
        ...s,
        duration: parseSparkDate(s.completionTime) - parseSparkDate(s.firstTaskLaunchedTime),
      })),
    [st.data],
  );
  const maxDur = Math.max(1, ...rows.map((r) => (Number.isFinite(r.duration) ? r.duration : 0)));
  if (st.error) return <ErrorNote error={st.error} />;
  if (!st.data) return <Loading what="stages" />;
  return (
    <table className="grid-table">
      <thead>
        <tr>
          <th>Stage</th>
          <th>Description</th>
          <th className="r">Tasks</th>
          <th className="r">Duration</th>
          <th className="r">Input</th>
          <th className="r">Shuffle read</th>
          <th className="r">Shuffle write</th>
          <th className="r">Spill</th>
          <th className="r">GC</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((s) => {
          const key = `${s.stageId}.${s.attemptId}`;
          const isOpen = open === key;
          return [
            <tr key={key} id={`stage-${key}`} className="cursor-pointer" onClick={() => setOpen(isOpen ? null : key)} aria-expanded={isOpen}>
              <td className="num whitespace-nowrap">
                {s.stageId}
                {s.attemptId ? <span className="text-mist">.{s.attemptId}</span> : null}
                {s.status !== "COMPLETE" && <span className="ml-2 text-[12px] text-heat-3">{s.status.toLowerCase()}</span>}
              </td>
              <td className="max-w-[360px] truncate" title={s.name}>
                {s.name}
              </td>
              <td className="r num">
                {count(s.numTasks)}
                {s.numFailedTasks > 0 && <span className="text-heat-3"> ({s.numFailedTasks} failed)</span>}
              </td>
              <td className="r num">
                <div className="flex items-center justify-end gap-2">
                  <span className="h-1.5 rounded-sm" style={{ width: Number.isFinite(s.duration) ? 4 + (60 * s.duration) / maxDur : 0, background: heat(0.25 + 0.75 * (s.duration / maxDur)) }} />
                  {Number.isFinite(s.duration) ? ms(s.duration) : "–"}
                </div>
              </td>
              <td className="r num text-mist">{s.inputBytes ? bytes(s.inputBytes) : ""}</td>
              <td className="r num text-mist">{s.shuffleReadBytes ? bytes(s.shuffleReadBytes) : ""}</td>
              <td className="r num text-mist">{s.shuffleWriteBytes ? bytes(s.shuffleWriteBytes) : ""}</td>
              <td className="r num" style={{ color: s.diskBytesSpilled ? "#ea7426" : undefined }}>
                {s.diskBytesSpilled ? bytes(s.diskBytesSpilled) : ""}
              </td>
              <td className="r num text-mist">{s.executorRunTime ? pct(s.jvmGcTime / s.executorRunTime) : ""}</td>
            </tr>,
            isOpen && (
              <tr key={key + "-d"}>
                <td colSpan={9} className="bg-steel-1">
                  <StageDistribution id={id} attempt={attempt} stage={s.stageId} stageAttempt={s.attemptId} />
                </td>
              </tr>
            ),
          ];
        })}
      </tbody>
    </table>
  );
}

function StageDistribution({ id, attempt, stage, stageAttempt }: { id: string; attempt: string | null; stage: number; stageAttempt: number }) {
  const d = useLoad(() => api.stageTasks(id, attempt, stage, stageAttempt), [id, attempt, stage, stageAttempt]);
  if (d.error) return <ErrorNote error={d.error} />;
  if (!d.data) return <Loading what="tasks" />;
  const tasks = [...d.data.tasks].sort((a, b) => a.durationMs - b.durationMs);
  if (tasks.length === 0) return <p className="text-mist py-3">No successful tasks retained for this stage.</p>;
  const med = Math.max(1, tasks[Math.floor(tasks.length / 2)].durationMs);
  const max = Math.max(1, tasks[tasks.length - 1].durationMs);
  const w = 900;
  const h = 120;
  const bw = w / tasks.length;
  return (
    <div className="py-3">
      <div className="flex gap-8 text-[13px] num mb-2">
        <span>{count(tasks.length)} successful tasks, sorted by duration</span>
        <span className="text-mist">median {ms(med)}</span>
        <span className="text-mist">slowest {ms(max)} ({(max / med).toFixed(1)}× median)</span>
      </div>
      <svg viewBox={`0 0 ${w} ${h}`} width="100%" height={h} preserveAspectRatio="none" role="img" aria-label="Task durations sorted, slowest on the right">
        {tasks.map((t, i) => {
          const bh = Math.max(1, (t.durationMs / max) * (h - 2));
          const r = t.durationMs / med;
          return <rect key={t.taskId} x={i * bw} y={h - bh} width={Math.max(bw - (bw > 3 ? 1 : 0), 0.5)} height={bh} fill={heat(Math.min(1, 0.1 + Math.log2(Math.max(r, 1)) / 3.2))} />;
        })}
      </svg>
      <div className="text-[12.5px] text-mist mt-2">
        Slowest tasks:{" "}
        {tasks
          .slice(-5)
          .reverse()
          .map((t) => `task ${t.taskId} on executor ${t.executorId} ${ms(t.durationMs)}${t.shuffleReadBytes ? `, ${bytes(t.shuffleReadBytes)} shuffle read` : ""}`)
          .join("; ")}
      </div>
    </div>
  );
}

// ----------------------------------------------------------------- executors

interface ExecRow {
  id: string;
  hostPort: string;
  isActive: boolean;
  totalCores: number;
  totalTasks: number;
  failedTasks: number;
  totalDuration: number;
  totalGCTime: number;
  totalInputBytes: number;
  totalShuffleRead: number;
  totalShuffleWrite: number;
  addTime: string;
  removeTime?: string;
  removeReason?: string;
}

function StreamingTab({ id, attempt, running }: { id: string; attempt: string | null; running: boolean }) {
  const r = useLoad(() => api.streaming(id, attempt), [id, attempt], running ? 10_000 : undefined);
  const [open, setOpen] = useState<string | null>(null);
  if (r.error) return <ErrorNote error={r.error} />;
  if (!r.data) return <Loading what="streaming queries" />;
  const qs = r.data.queries;
  if (!qs.length) return <Empty title="No streaming queries">This application's log has no Structured Streaming progress.</Empty>;
  const sel = qs.find((q) => q.runId === open) ?? qs[0];
  return (
    <div>
      <table className="grid-table">
        <thead>
          <tr>
            <th>Query</th>
            <th>Status</th>
            <th>Started</th>
            <th className="r">Batches</th>
            <th className="r">In, rows/s</th>
            <th className="r">Processed, rows/s</th>
            <th className="r">Last batch</th>
            <th className="r">State rows</th>
          </tr>
        </thead>
        <tbody>
          {qs.map((q) => {
            const last = q.progress[q.progress.length - 1];
            const behind = last && last.inputRowsPerSecond != null && last.processedRowsPerSecond != null && last.inputRowsPerSecond > last.processedRowsPerSecond * 1.2;
            return (
              <tr key={q.runId} className={`cursor-pointer ${q.runId === sel.runId ? "bg-steel-1" : ""}`} onClick={() => setOpen(q.runId)}>
                <td>
                  <div className="font-medium">{q.name ?? <span className="text-mist">unnamed</span>}</div>
                  <div className="code text-[12px] text-mist">run {q.runId}</div>
                </td>
                <td>{q.active ? <span className="text-run">Running</span> : q.exception ? <span className="text-fail">Failed</span> : <span className="text-ok">Stopped</span>}</td>
                <td className="num text-mist">{when(q.startMs)}</td>
                <td className="r num">{count(q.batchesSeen)}</td>
                <td className={`r num ${behind ? "text-heat-3" : ""}`}>{last?.inputRowsPerSecond != null ? count(Math.round(last.inputRowsPerSecond)) : "–"}</td>
                <td className="r num">{last?.processedRowsPerSecond != null ? count(Math.round(last.processedRowsPerSecond)) : "–"}</td>
                <td className="r num">{last ? ms(last.batchDurationMs) : "–"}</td>
                <td className="r num text-mist">{last ? count(last.stateRowsTotal) : "–"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <StreamingRun q={sel} />
    </div>
  );
}

function StreamingRun({ q }: { q: StreamingQuery }) {
  const last = q.progress[q.progress.length - 1];
  return (
    <section className="mt-8">
      <h3 className="font-medium mb-1">{q.name ?? q.id}</h3>
      <p className="text-mist text-[13px] mb-4">
        The last {q.progress.length} of {count(q.batchesSeen)} batches
        {q.batchesSeen > q.progress.length && " (spark.sql.streaming.ui.retainedProgressUpdates)"}.
        {last?.watermark && <> Watermark {last.watermark}.</>}
      </p>
      {q.exception && <ErrorNote error={q.exception} />}
      <div className="grid lg:grid-cols-2 gap-8">
        <figure>
          <figcaption className="text-[13px] mb-1">
            Rows per second: <span className="text-heat-3">arriving</span> and <span className="text-cool">processed</span>
          </figcaption>
          <Lines series={[q.progress.map((p) => p.inputRowsPerSecond), q.progress.map((p) => p.processedRowsPerSecond)]} colors={["var(--color-heat-3)", "var(--color-cool)"]} />
        </figure>
        <figure>
          <figcaption className="text-[13px] mb-1">Batch duration</figcaption>
          <Lines series={[q.progress.map((p) => p.batchDurationMs)]} colors={["var(--color-ink)"]} format={ms} />
        </figure>
      </div>
      {last && (
        <div className="grid lg:grid-cols-2 gap-8 mt-6">
          <div>
            <h4 className="text-[13px] text-mist mb-2">Where batch {last.batchId} spent its time</h4>
            <dl className="grid grid-cols-[1fr_auto] gap-x-6 gap-y-1">
              {last.durationsMs
                .filter(([k]) => k !== "triggerExecution")
                .sort((a, b) => b[1] - a[1])
                .map(([k, v]) => (
                  <div key={k} className="contents">
                    <dt className="code text-[12.5px]">{k}</dt>
                    <dd className="num r">{ms(v)}</dd>
                  </div>
                ))}
            </dl>
          </div>
          <div>
            <h4 className="text-[13px] text-mist mb-2">Sources and sink</h4>
            {last.sources.map((s) => (
              <div key={s.description} className="mb-2">
                <div className="code text-[12.5px] break-all">{s.description}</div>
                <div className="text-mist text-[12.5px] num">
                  {count(s.numInputRows)} rows in the last batch
                  {s.maxOffsetsBehindLatest != null && <>, up to {count(s.maxOffsetsBehindLatest)} offsets behind</>}
                </div>
              </div>
            ))}
            {last.sink && <div className="code text-[12.5px] break-all text-mist">→ {last.sink}</div>}
          </div>
        </div>
      )}
    </section>
  );
}

/** A small line chart over batches; gaps where a value is missing. */
function Lines({ series, colors, format = (v: number) => count(Math.round(v)) }: { series: (number | null)[][]; colors: string[]; format?: (v: number) => string }) {
  const W = 560;
  const H = 140;
  const n = Math.max(...series.map((s) => s.length));
  const max = Math.max(1, ...series.flat().filter((v): v is number => v != null));
  const x = (i: number) => (n <= 1 ? W / 2 : (i / (n - 1)) * (W - 8) + 4);
  const y = (v: number) => H - 4 - (v / max) * (H - 12);
  const path = (s: (number | null)[]) =>
    s.map((v, i) => (v == null ? "" : `${i && s[i - 1] != null ? "L" : "M"}${x(i).toFixed(1)},${y(v).toFixed(1)}`)).join("");
  return (
    <div>
      <svg viewBox={`0 0 ${W} ${H}`} className="w-full h-[140px] bg-steel-1 rounded" preserveAspectRatio="none" role="img">
        {series.map((s, i) => (
          <path key={i} d={path(s)} fill="none" stroke={colors[i]} strokeWidth={1.5} vectorEffect="non-scaling-stroke" />
        ))}
      </svg>
      <div className="flex justify-between text-[12px] text-mist num mt-1">
        <span>0</span>
        <span>peak {format(max)}</span>
      </div>
    </div>
  );
}

function ExecutorsTab({ id, attempt }: { id: string; attempt: string | null }) {
  const ex = useLoad(() => api.v1<ExecRow[]>(`applications/${appBase(id, attempt)}/allexecutors`), [id, attempt]);
  if (ex.error) return <ErrorNote error={ex.error} />;
  if (!ex.data) return <Loading what="executors" />;
  const maxDur = Math.max(1, ...ex.data.map((e) => e.totalDuration));
  return (
    <table className="grid-table">
      <thead>
        <tr>
          <th>Executor</th>
          <th>Host</th>
          <th className="r">Cores</th>
          <th className="r">Tasks</th>
          <th className="r">Task time</th>
          <th className="r">GC</th>
          <th className="r">Input</th>
          <th className="r">Shuffle read</th>
          <th>Removed</th>
        </tr>
      </thead>
      <tbody>
        {ex.data.map((e) => (
          <tr key={e.id}>
            <td className="num">
              {e.id}
              {!e.isActive && <span className="text-mist"> (removed)</span>}
            </td>
            <td className="text-mist">{e.hostPort}</td>
            <td className="r num">{e.totalCores}</td>
            <td className="r num">
              {count(e.totalTasks)}
              {e.failedTasks > 0 && <span className="text-heat-3"> ({e.failedTasks} failed)</span>}
            </td>
            <td className="r num">
              <div className="flex items-center justify-end gap-2">
                <span className="h-1.5 rounded-sm" style={{ width: 4 + (60 * e.totalDuration) / maxDur, background: heat(0.25 + 0.75 * (e.totalDuration / maxDur)) }} />
                {ms(e.totalDuration)}
              </div>
            </td>
            <td className="r num text-mist">{e.totalDuration ? pct(e.totalGCTime / e.totalDuration) : "–"}</td>
            <td className="r num text-mist">{bytes(e.totalInputBytes)}</td>
            <td className="r num text-mist">{bytes(e.totalShuffleRead)}</td>
            <td className="text-mist max-w-[320px] truncate" title={e.removeReason}>
              {e.removeReason ?? ""}
            </td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

// ---------------------------------------------------------------------- cost

function CostTab({ d }: { d: Diagnostics }) {
  const c = d.cost;
  const max = Math.max(0.0001, ...c.executors.map((e) => e.usd));
  return (
    <div className="grid lg:grid-cols-[minmax(0,1fr)_360px] gap-10">
      <div>
        <p className="text-[34px] font-semibold num leading-none mb-1">{usd(c.total_usd)}</p>
        <p className="text-mist mb-6">
          estimated from {c.core_hours.toFixed(2)} core-hours and {c.memory_gb_hours.toFixed(1)} GiB-hours, of which {pct(d.utilization.idle_fraction)} of core time was idle
        </p>
        <table className="grid-table">
          <thead>
            <tr>
              <th>Executor</th>
              <th className="r">Cores</th>
              <th className="r">Memory</th>
              <th className="r">Alive for</th>
              <th className="r">Cost</th>
            </tr>
          </thead>
          <tbody>
            {[...c.executors]
              .sort((a, b) => b.usd - a.usd)
              .map((e) => (
                <tr key={e.executor_id}>
                  <td className="num">{e.executor_id}</td>
                  <td className="r num">{e.cores}</td>
                  <td className="r num">{e.memory_gb.toFixed(1)} GiB</td>
                  <td className="r num">{ms(e.hours * 3_600_000)}</td>
                  <td className="r num">
                    <div className="flex items-center justify-end gap-2">
                      <span className="h-1.5 rounded-sm" style={{ width: 4 + (60 * e.usd) / max, background: heat(0.3 + 0.7 * (e.usd / max)) }} />
                      {usd(e.usd)}
                    </div>
                  </td>
                </tr>
              ))}
          </tbody>
        </table>
      </div>
      <aside className="text-[13.5px]">
        <h2 className="font-medium mb-2">How this is estimated</h2>
        <ul className="space-y-2 text-mist list-disc pl-4">
          {c.assumptions.map((a) => (
            <li key={a}>{a}</li>
          ))}
        </ul>
        <p className="text-mist mt-4">
          Set your own prices with <span className="code">ember.cost.vcpuHourUsd</span>, <span className="code">ember.cost.memoryGbHourUsd</span> and{" "}
          <span className="code">ember.cost.spotDiscount</span>.
        </p>
      </aside>
    </div>
  );
}
