// The app views that mirror the classic Spark UI (jobs, environment) and the
// overview built from the same data: Spark's own REST API (/api/v1).
import { useMemo, useState, type ReactNode } from "react";
import { api, appBase } from "../api";
import { bytes, count, ms } from "../format";
import { useLoad } from "../hooks";
import { Empty, ErrorNote, Loading } from "../components/ui";

export const sparkDate = (s?: string | null) => (s ? Date.parse(s.replace("GMT", "Z")) : NaN);
const v1 = <T,>(id: string, attempt: string | null, rest: string) => api.v1<T>(`applications/${appBase(id, attempt)}/${rest}`);

export interface JobRow {
  jobId: number;
  name: string;
  description?: string;
  jobGroup?: string;
  submissionTime?: string;
  completionTime?: string;
  status: "SUCCEEDED" | "FAILED" | "RUNNING" | "UNKNOWN";
  stageIds: number[];
  numTasks: number;
  numActiveTasks: number;
  numCompletedTasks: number;
  numSkippedTasks: number;
  numFailedTasks: number;
  numKilledTasks: number;
  numCompletedStages: number;
  numSkippedStages: number;
  numFailedStages: number;
  numActiveStages: number;
}

export interface StageRow {
  stageId: number;
  attemptId: number;
  name: string;
  status: string;
  numTasks: number;
  numCompleteTasks: number;
  numFailedTasks: number;
  numActiveTasks: number;
  submissionTime?: string;
  completionTime?: string;
  executorRunTime: number;
  executorCpuTime: number;
  executorDeserializeTime: number;
  resultSerializationTime: number;
  jvmGcTime: number;
  shuffleFetchWaitTime?: number;
  shuffleWriteTime?: number;
  inputBytes: number;
  outputBytes: number;
  shuffleReadBytes: number;
  shuffleWriteBytes: number;
  memoryBytesSpilled: number;
  diskBytesSpilled: number;
}

interface ExecRow {
  id: string;
  totalCores: number;
  totalDuration: number;
  totalTasks: number;
  failedTasks: number;
  isActive: boolean;
  addTime?: string;
  removeTime?: string;
}

const STATUS_COLOR: Record<string, string> = {
  SUCCEEDED: "var(--color-ok)",
  COMPLETE: "var(--color-ok)",
  FAILED: "var(--color-fail)",
  RUNNING: "var(--color-run)",
  ACTIVE: "var(--color-run)",
  KILLED: "var(--color-faint)",
  SKIPPED: "var(--color-steel-3)",
};

function Section({ title, aside, children }: { title: string; aside?: ReactNode; children: ReactNode }) {
  return (
    <section className="mb-9">
      <div className="flex items-baseline justify-between gap-4 mb-3">
        <h2 className="text-[16px] font-semibold tracking-tight">{title}</h2>
        {aside && <div className="text-[12.5px] text-mist num">{aside}</div>}
      </div>
      {children}
    </section>
  );
}

/** Succeeded / failed / running / skipped as one bar, like the Spark UI's progress bars. */
export function Progress({ done, failed = 0, running = 0, skipped = 0, total }: { done: number; failed?: number; running?: number; skipped?: number; total: number }) {
  const t = Math.max(1, total);
  const seg = (n: number, c: string) => (n > 0 ? <span style={{ width: `${(n / t) * 100}%`, background: c }} /> : null);
  return (
    <div className="min-w-[150px]">
      <div className="h-2 rounded-full bg-steel-2 overflow-hidden flex" aria-hidden>
        {seg(done, "var(--color-ok)")}
        {seg(failed, "var(--color-fail)")}
        {seg(running, "var(--color-run)")}
        {seg(skipped, "var(--color-steel-3)")}
      </div>
      <div className="text-[12px] text-mist num mt-0.5">
        {count(done)}/{count(total)}
        {failed > 0 && <span className="text-fail"> · {count(failed)} failed</span>}
        {running > 0 && <span className="text-run"> · {count(running)} running</span>}
        {skipped > 0 && <span> · {count(skipped)} skipped</span>}
      </div>
    </div>
  );
}

// ------------------------------------------------------------------ charts

/** Intervals packed into as few lanes as possible (concurrent ones stack). */
function lanes<T>(items: { start: number; end: number; v: T }[]) {
  const sorted = [...items].sort((a, b) => a.start - b.start);
  const ends: number[] = [];
  return sorted.map((it) => {
    let lane = ends.findIndex((e) => e <= it.start);
    if (lane < 0) {
      lane = ends.length;
      ends.push(it.end);
    } else ends[lane] = it.end;
    return { ...it, lane };
  });
}

function TimeAxis({ t0, t1 }: { t0: number; t1: number }) {
  const ticks = 6;
  return (
    <div className="relative h-5 text-[11.5px] text-mist num border-t border-steel-2">
      {Array.from({ length: ticks + 1 }, (_, i) => (
        <span key={i} className="absolute top-1 whitespace-nowrap -translate-x-1/2 first:translate-x-0 last:-translate-x-full" style={{ left: `${(i / ticks) * 100}%` }}>
          {ms(((t1 - t0) * i) / ticks)}
        </span>
      ))}
    </div>
  );
}

/** Jobs over the run's life, one bar each, stacked where they overlap. */
function JobsGantt({ jobs, t0, t1, onJob }: { jobs: JobRow[]; t0: number; t1: number; onJob?: (j: JobRow) => void }) {
  const span = Math.max(1, t1 - t0);
  const packed = useMemo(
    () =>
      lanes(
        jobs
          .filter((j) => !isNaN(sparkDate(j.submissionTime)))
          .map((j) => {
            const s = sparkDate(j.submissionTime);
            const e = isNaN(sparkDate(j.completionTime)) ? t1 : sparkDate(j.completionTime);
            return { start: s, end: Math.max(e, s + span / 2000), v: j };
          }),
      ),
    [jobs, t1, span],
  );
  const n = Math.max(1, ...packed.map((p) => p.lane + 1));
  const rowH = n > 24 ? 6 : n > 10 ? 10 : 16;
  return (
    <div>
      <div className="relative bg-steel-1 rounded-md" style={{ height: n * (rowH + 3) + 6 }}>
        {packed.map((p) => (
          <button
            key={p.v.jobId}
            onClick={() => onJob?.(p.v)}
            title={`Job ${p.v.jobId}: ${p.v.name}\n${p.v.status.toLowerCase()}, ${ms(p.end - p.start)}, ${count(p.v.numTasks)} tasks`}
            className="absolute rounded-[3px] hover:brightness-125 focus-visible:outline-2"
            style={{
              left: `${((p.start - t0) / span) * 100}%`,
              width: `max(2px, ${((p.end - p.start) / span) * 100}%)`,
              top: 3 + p.lane * (rowH + 3),
              height: rowH,
              background: STATUS_COLOR[p.v.status] ?? "var(--color-faint)",
              opacity: p.v.status === "SUCCEEDED" ? 0.85 : 1,
            }}
          />
        ))}
      </div>
      <TimeAxis t0={t0} t1={t1} />
    </div>
  );
}

const TIME_PARTS: { key: string; label: string; color: string }[] = [
  { key: "cpu", label: "CPU", color: "var(--color-heat-3)" },
  { key: "gc", label: "GC", color: "var(--color-heat-1)" },
  { key: "fetch", label: "Shuffle fetch wait", color: "var(--color-cool)" },
  { key: "write", label: "Shuffle write", color: "color-mix(in srgb, var(--color-cool) 55%, var(--color-steel-0))" },
  { key: "deser", label: "Deserialize and serialize results", color: "var(--color-faint)" },
  { key: "other", label: "Other (I/O, waiting, off-CPU)", color: "var(--color-steel-3)" },
];

/** Splits executor run time into what it was spent on (Spark's task metrics). */
function timeParts(stages: StageRow[]) {
  let run = 0,
    cpu = 0,
    gc = 0,
    fetch = 0,
    write = 0,
    deser = 0;
  for (const s of stages) {
    run += s.executorRunTime + s.executorDeserializeTime + s.resultSerializationTime;
    cpu += s.executorCpuTime / 1e6;
    gc += s.jvmGcTime;
    fetch += s.shuffleFetchWaitTime ?? 0;
    write += (s.shuffleWriteTime ?? 0) / 1e6;
    deser += s.executorDeserializeTime + s.resultSerializationTime;
  }
  // CPU time includes GC on the task thread; keep the parts disjoint
  const cpuOnly = Math.max(0, cpu - gc);
  const known = cpuOnly + gc + fetch + write + deser;
  const parts: Record<string, number> = { cpu: cpuOnly, gc, fetch, write, deser, other: Math.max(0, run - known) };
  return { total: Math.max(run, known), parts };
}

function TimeBreakdown({ stages }: { stages: StageRow[] }) {
  const { total, parts } = timeParts(stages);
  if (total <= 0) return <p className="text-mist">No task time recorded yet.</p>;
  return (
    <div>
      <div className="h-7 rounded-md overflow-hidden flex" role="img" aria-label="Task time by activity">
        {TIME_PARTS.map((p) =>
          parts[p.key] > 0 ? <span key={p.key} title={`${p.label}: ${ms(parts[p.key])} (${((parts[p.key] / total) * 100).toFixed(1)}%)`} style={{ width: `${(parts[p.key] / total) * 100}%`, background: p.color }} /> : null,
        )}
      </div>
      <ul className="flex flex-wrap gap-x-6 gap-y-1.5 mt-3 text-[13px]">
        {TIME_PARTS.map((p) => (
          <li key={p.key} className="flex items-center gap-2">
            <span className="w-2.5 h-2.5 rounded-sm" style={{ background: p.color }} aria-hidden />
            <span>{p.label}</span>
            <span className="text-mist num">
              {ms(parts[p.key])}, {((parts[p.key] / total) * 100).toFixed(parts[p.key] / total < 0.1 ? 1 : 0)}%
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

/** Horizontal bars, largest first. */
function Bars({ rows, format, color = "var(--color-heat-3)", onRow }: { rows: { key: string; label: ReactNode; value: number; title?: string }[]; format: (v: number) => string; color?: string; onRow?: (k: string) => void }) {
  const max = Math.max(1, ...rows.map((r) => r.value));
  return (
    <ul className="space-y-1.5">
      {rows.map((r) => (
        <li key={r.key}>
          <button onClick={() => onRow?.(r.key)} className="w-full grid grid-cols-[minmax(0,1.3fr)_minmax(0,2fr)_72px] items-center gap-3 text-left group">
            <span className="truncate text-[13px] group-hover:underline decoration-steel-3 underline-offset-4" title={r.title}>
              {r.label}
            </span>
            <span className="h-3.5 bg-steel-1 rounded-sm overflow-hidden">
              <span className="block h-full rounded-sm" style={{ width: `${(r.value / max) * 100}%`, background: color }} />
            </span>
            <span className="text-right num text-[13px]">{format(r.value)}</span>
          </button>
        </li>
      ))}
    </ul>
  );
}

/** Running executors over time, a step line. */
function ExecutorSteps({ execs, t0, t1 }: { execs: ExecRow[]; t0: number; t1: number }) {
  const span = Math.max(1, t1 - t0);
  const ev: [number, number][] = [];
  for (const e of execs) {
    if (e.id === "driver") continue;
    const a = sparkDate(e.addTime);
    if (isNaN(a)) continue;
    ev.push([a, 1]);
    const r = sparkDate(e.removeTime);
    if (!isNaN(r)) ev.push([r, -1]);
  }
  ev.sort((a, b) => a[0] - b[0]);
  let n = 0;
  const pts: [number, number][] = [[0, 0]];
  for (const [t, d] of ev) {
    const x = Math.min(1, Math.max(0, (t - t0) / span));
    pts.push([x, n]);
    n += d;
    pts.push([x, n]);
  }
  pts.push([1, n]);
  const max = Math.max(1, ...pts.map((p) => p[1]));
  const W = 1000,
    H = 60;
  const d = pts.map((p, i) => `${i ? "L" : "M"}${(p[0] * W).toFixed(1)},${(H - (p[1] / max) * (H - 4)).toFixed(1)}`).join("");
  return (
    <div>
      <div className="flex items-end gap-3">
        <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className="w-full h-[60px]" role="img" aria-label="Executors over time">
          <path d={`${d}L${W},${H}L0,${H}Z`} fill="var(--color-tint-cool)" />
          <path d={d} fill="none" stroke="var(--color-cool)" strokeWidth={1.5} vectorEffect="non-scaling-stroke" />
        </svg>
        <span className="text-[12px] text-mist num w-10 shrink-0 -mb-1">max {max}</span>
      </div>
      <TimeAxis t0={t0} t1={t1} />
    </div>
  );
}

// ---------------------------------------------------------------- overview

export function OverviewTab({ id, attempt, onStage, onJobs }: { id: string; attempt: string | null; onStage: (s: string) => void; onJobs: () => void }) {
  const jobs = useLoad(() => v1<JobRow[]>(id, attempt, "jobs"), [id, attempt]);
  const stages = useLoad(() => v1<StageRow[]>(id, attempt, "stages"), [id, attempt]);
  const execs = useLoad(() => v1<ExecRow[]>(id, attempt, "allexecutors"), [id, attempt]);
  const err = jobs.error || stages.error;
  if (err) return <ErrorNote error={err} />;
  if (!jobs.data || !stages.data) return <Loading what="jobs and stages" />;
  const js = jobs.data;
  const ss = stages.data;
  if (js.length === 0) return <Empty title="No jobs yet">This application has not run a job.</Empty>;

  const times = js.flatMap((j) => [sparkDate(j.submissionTime), sparkDate(j.completionTime)]).filter((t) => !isNaN(t));
  const t0 = Math.min(...times);
  const t1 = Math.max(...times, js.some((j) => j.status === "RUNNING") ? Date.now() : -Infinity);
  const by = (st: string) => js.filter((j) => j.status === st).length;
  const sum = (f: (s: StageRow) => number) => ss.reduce((a, s) => a + (f(s) || 0), 0);
  const slow = [...ss].sort((a, b) => b.executorRunTime - a.executorRunTime).slice(0, 10);
  const spill = sum((s) => s.diskBytesSpilled);

  return (
    <div className="pt-6">
      <Section
        title="Jobs over time"
        aside={
          <span>
            {count(js.length)} jobs: <span className="text-ok">{count(by("SUCCEEDED"))} succeeded</span>
            {by("FAILED") > 0 && <span className="text-fail">, {count(by("FAILED"))} failed</span>}
            {by("RUNNING") > 0 && <span className="text-run">, {count(by("RUNNING"))} running</span>}
            {" · "}
            <button onClick={onJobs} className="text-cool hover:underline">
              all jobs
            </button>
          </span>
        }
      >
        <JobsGantt jobs={js} t0={t0} t1={t1} onJob={onJobs} />
      </Section>

      <Section title="Where task time went" aside={`${ms(sum((s) => s.executorRunTime))} of executor run time`}>
        <TimeBreakdown stages={ss} />
      </Section>

      <div className="grid lg:grid-cols-2 gap-x-12">
        <Section title="Stages that took the most task time">
          <Bars
            rows={slow.map((s) => ({
              key: `${s.stageId}.${s.attemptId}`,
              title: s.name,
              label: (
                <>
                  <span className="num font-medium mr-2">Stage {s.stageId}{s.attemptId ? `.${s.attemptId}` : ""}</span>
                  <span className="text-mist">{s.name.replace(/ at .*\//, " at …/")}</span>
                </>
              ),
              value: s.executorRunTime,
            }))}
            format={ms}
            onRow={onStage}
          />
        </Section>
        <Section title="Data moved">
          <dl className="grid grid-cols-2 gap-x-8 gap-y-5">
            {[
              ["Input read", sum((s) => s.inputBytes)],
              ["Output written", sum((s) => s.outputBytes)],
              ["Shuffle read", sum((s) => s.shuffleReadBytes)],
              ["Shuffle written", sum((s) => s.shuffleWriteBytes)],
            ].map(([k, v]) => (
              <div key={k as string}>
                <dt className="text-[12.5px] text-mist">{k}</dt>
                <dd className="text-[22px] font-medium num leading-tight">{bytes(v as number)}</dd>
              </div>
            ))}
            <div className="col-span-2 text-[13px]">
              {spill > 0 ? (
                <span className="text-heat-4">
                  {bytes(spill)} spilled to disk ({bytes(sum((s) => s.memoryBytesSpilled))} in memory form) across {count(ss.filter((s) => s.diskBytesSpilled > 0).length)} stages
                </span>
              ) : (
                <span className="text-mist">Nothing spilled to disk.</span>
              )}
            </div>
          </dl>
        </Section>
      </div>

      {execs.data && execs.data.length > 1 && (
        <Section title="Executors over time" aside={`${count(execs.data.filter((e) => e.id !== "driver").length)} executors, ${count(execs.data.filter((e) => e.id !== "driver").reduce((a, e) => a + e.totalCores, 0))} cores in total`}>
          <ExecutorSteps execs={execs.data} t0={t0} t1={t1} />
        </Section>
      )}
    </div>
  );
}

// -------------------------------------------------------------------- jobs

export function JobsTable({ id, attempt, onStage, timeline }: { id: string; attempt: string | null; onStage: (s: string) => void; timeline: ReactNode }) {
  const jobs = useLoad(() => v1<JobRow[]>(id, attempt, "jobs"), [id, attempt]);
  const [status, setStatus] = useState<string>("");
  const [showTimeline, setShowTimeline] = useState(false);
  if (jobs.error) return <ErrorNote error={jobs.error} />;
  if (!jobs.data) return <Loading what="jobs" />;
  const js = jobs.data;
  const times = js.flatMap((j) => [sparkDate(j.submissionTime), sparkDate(j.completionTime)]).filter((t) => !isNaN(t));
  const t0 = Math.min(...times);
  const t1 = Math.max(...times, js.some((j) => j.status === "RUNNING") ? Date.now() : -Infinity);
  const shown = status ? js.filter((j) => j.status === status) : js;
  const counts = ["RUNNING", "SUCCEEDED", "FAILED"].map((s) => [s, js.filter((j) => j.status === s).length] as const).filter(([, n]) => n > 0);
  return (
    <div className="pt-6">
      {js.length > 0 && (
        <Section title="Event timeline" aside={<button onClick={() => setShowTimeline((v) => !v)} className="text-cool hover:underline">{showTimeline ? "Show jobs" : "Show every task"}</button>}>
          {showTimeline ? timeline : <JobsGantt jobs={js} t0={t0} t1={t1} />}
        </Section>
      )}
      <div className="flex items-center gap-2 mb-3" role="radiogroup" aria-label="Filter jobs by status">
        {[["", "All", js.length] as const, ...counts.map(([s, n]) => [s, s[0] + s.slice(1).toLowerCase(), n] as const)].map(([s, label, n]) => (
          <button key={s} role="radio" aria-checked={status === s} onClick={() => setStatus(s)} className={`px-3 h-8 rounded-md text-[13px] border ${status === s ? "border-cool bg-[var(--color-tint-cool)]" : "border-steel-3 hover:bg-steel-1"}`}>
            {label} <span className="text-mist num">{count(n)}</span>
          </button>
        ))}
      </div>
      <table className="grid-table">
        <thead>
          <tr>
            <th>Job</th>
            <th>Description</th>
            <th>Submitted</th>
            <th className="r">Duration</th>
            <th>Stages</th>
            <th>Tasks</th>
          </tr>
        </thead>
        <tbody>
          {shown.map((j) => {
            const s = sparkDate(j.submissionTime);
            const e = sparkDate(j.completionTime);
            return (
              <tr key={j.jobId}>
                <td className="num whitespace-nowrap">
                  {j.jobId}
                  {j.status !== "SUCCEEDED" && (
                    <span className="ml-2 text-[12px]" style={{ color: STATUS_COLOR[j.status] }}>
                      {j.status.toLowerCase()}
                    </span>
                  )}
                  {j.jobGroup && <div className="text-[12px] text-mist">{j.jobGroup}</div>}
                </td>
                <td className="max-w-[460px]">
                  <div className="truncate" title={j.description ?? j.name}>
                    {j.description ?? j.name}
                  </div>
                  <div className="text-[12px] text-mist">
                    {j.stageIds.slice(0, 12).map((sid, i) => (
                      <button key={sid} onClick={() => onStage(`${sid}.0`)} className="hover:text-cool hover:underline num">
                        {i ? ", " : "stages "}
                        {sid}
                      </button>
                    ))}
                    {j.stageIds.length > 12 && ` and ${j.stageIds.length - 12} more`}
                  </div>
                </td>
                <td className="num text-mist whitespace-nowrap">{isNaN(s) ? "" : new Date(s).toLocaleString()}</td>
                <td className="r num">{isNaN(s) ? "" : ms((isNaN(e) ? Date.now() : e) - s)}</td>
                <td>
                  <Progress done={j.numCompletedStages} failed={j.numFailedStages} running={j.numActiveStages} skipped={j.numSkippedStages} total={j.numCompletedStages + j.numFailedStages + j.numActiveStages + j.numSkippedStages + Math.max(0, j.stageIds.length - (j.numCompletedStages + j.numFailedStages + j.numActiveStages + j.numSkippedStages))} />
                </td>
                <td>
                  <Progress done={j.numCompletedTasks} failed={j.numFailedTasks} running={j.numActiveTasks} skipped={j.numSkippedTasks} total={j.numTasks} />
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

// ------------------------------------------------------------- environment

interface Env {
  runtime: Record<string, string>;
  sparkProperties: [string, string][];
  hadoopProperties: [string, string][];
  systemProperties: [string, string][];
  metricsProperties?: [string, string][];
  classpathEntries: [string, string][];
}

export function EnvironmentTab({ id, attempt }: { id: string; attempt: string | null }) {
  const env = useLoad(() => v1<Env>(id, attempt, "environment"), [id, attempt]);
  const [part, setPart] = useState<"spark" | "hadoop" | "system" | "classpath">("spark");
  const [q, setQ] = useState("");
  if (env.error) return <ErrorNote error={env.error} />;
  if (!env.data) return <Loading what="the environment" />;
  const e = env.data;
  const rows = { spark: e.sparkProperties, hadoop: e.hadoopProperties, system: e.systemProperties, classpath: e.classpathEntries }[part] ?? [];
  const ql = q.toLowerCase();
  const shown = ql ? rows.filter(([k, v]) => k.toLowerCase().includes(ql) || v.toLowerCase().includes(ql)) : rows;
  return (
    <div className="pt-6">
      <dl className="flex flex-wrap gap-x-10 gap-y-3 mb-6">
        {Object.entries(e.runtime).map(([k, v]) => (
          <div key={k}>
            <dt className="text-[12.5px] text-mist">{k.replace(/([A-Z])/g, " $1").replace(/^./, (c) => c.toUpperCase())}</dt>
            <dd className="code">{v}</dd>
          </div>
        ))}
      </dl>
      <div className="flex flex-wrap items-center gap-2 mb-3">
        {(
          [
            ["spark", "Spark properties", e.sparkProperties.length],
            ["hadoop", "Hadoop properties", e.hadoopProperties.length],
            ["system", "System properties", e.systemProperties.length],
            ["classpath", "Classpath", e.classpathEntries.length],
          ] as const
        ).map(([k, label, n]) => (
          <button key={k} onClick={() => setPart(k)} aria-pressed={part === k} className={`px-3 h-8 rounded-md text-[13px] border ${part === k ? "border-cool bg-[var(--color-tint-cool)]" : "border-steel-3 hover:bg-steel-1"}`}>
            {label} <span className="text-mist num">{count(n)}</span>
          </button>
        ))}
        <input value={q} onChange={(ev) => setQ(ev.target.value)} placeholder="Filter by name or value" aria-label="Filter properties" className="ml-auto w-72 h-8 bg-steel-1 border border-steel-3 rounded-md px-3 placeholder:text-mist/70" />
      </div>
      {shown.length === 0 ? (
        <Empty title="Nothing matches">No {part} entries contain “{q}”.</Empty>
      ) : (
        <table className="grid-table">
          <thead>
            <tr>
              <th className="w-[38%]">{part === "classpath" ? "Resource" : "Name"}</th>
              <th>{part === "classpath" ? "Source" : "Value"}</th>
            </tr>
          </thead>
          <tbody>
            {shown.map(([k, v]) => (
              <tr key={k}>
                <td className="code break-all">{k}</td>
                <td className="code break-all text-mist">{v}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}
