import { SearchInput } from "../components/SearchInput";
// Engine overview, jobs timeline, and environment inspector.
import { useMemo, useState, type ReactNode } from "react";
import { api, appBase } from "../api";
import { bytes, count, ms } from "../format";
import { useLoad } from "../hooks";
import { CopyButton, Empty, ErrorNote, Loading } from "../components/ui";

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
    <section className="card p-5 mb-5">
      <div className="flex flex-wrap items-baseline justify-between gap-4 mb-3">
        <h2 className="text-[15.5px] font-semibold tracking-tight">{title}</h2>
        {aside && <div className="text-[12.5px] text-mist num">{aside}</div>}
      </div>
      {children}
    </section>
  );
}

/** Succeeded / failed / running / skipped as one bar. */
export function Progress({ done, failed = 0, running = 0, skipped = 0, total }: { done: number; failed?: number; running?: number; skipped?: number; total: number }) {
  const t = Math.max(1, total);
  const seg = (n: number, c: string) => (n > 0 ? <span style={{ width: `${(n / t) * 100}%`, background: c }} /> : null);
  return (
    <div className="min-w-[140px]">
      <div className="h-1.5 rounded-full bg-steel-2 overflow-hidden flex" aria-hidden>
        {seg(done, "var(--color-ok)")}
        {seg(failed, "var(--color-fail)")}
        {seg(running, "var(--color-run)")}
        {seg(skipped, "var(--color-steel-3)")}
      </div>
      <div className="text-[11.5px] text-mist num mt-0.5">
        {count(done)}/{count(total)}
        {failed > 0 && <span className="text-fail font-medium"> · {count(failed)} failed</span>}
        {running > 0 && <span className="text-run font-medium"> · {count(running)} active</span>}
        {skipped > 0 && <span> · {count(skipped)} skipped</span>}
      </div>
    </div>
  );
}

// ------------------------------------------------------------------ charts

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
    <div className="relative h-5 text-[11px] text-mist num border-t border-steel-2 mt-1">
      {Array.from({ length: ticks + 1 }, (_, i) => (
        <span key={i} className="absolute top-1 whitespace-nowrap -translate-x-1/2 first:translate-x-0 last:-translate-x-full" style={{ left: `${(i / ticks) * 100}%` }}>
          {ms(((t1 - t0) * i) / ticks)}
        </span>
      ))}
    </div>
  );
}

const MAX_GANTT_JOBS = 400;

/** Jobs over time, capped at latest 400 jobs so long-running engines stay 60fps. */
function JobsGantt({ jobs, t0, t1, onJob }: { jobs: JobRow[]; t0: number; t1: number; onJob?: (j: JobRow) => void }) {
  const capped = jobs.length > MAX_GANTT_JOBS ? jobs.slice(0, MAX_GANTT_JOBS) : jobs;
  const span = Math.max(1, t1 - t0);
  const packed = useMemo(
    () =>
      lanes(
        capped
          .filter((j) => !isNaN(sparkDate(j.submissionTime)))
          .map((j) => {
            const s = sparkDate(j.submissionTime);
            const e = isNaN(sparkDate(j.completionTime)) ? t1 : sparkDate(j.completionTime);
            return { start: s, end: Math.max(e, s + span / 2000), v: j };
          }),
      ),
    [capped, t1, span],
  );
  const n = Math.min(40, Math.max(1, ...packed.map((p) => p.lane + 1)));
  const rowH = n > 24 ? 5 : n > 10 ? 9 : 14;
  return (
    <div>
      {jobs.length > MAX_GANTT_JOBS && (
        <div className="text-[11.5px] text-mist mb-1.5">
          Showing latest {MAX_GANTT_JOBS} of {count(jobs.length)} jobs in timeline for smooth rendering.
        </div>
      )}
      <div className="relative bg-steel-1 rounded-lg border border-steel-2/70 overflow-hidden" style={{ height: n * (rowH + 3) + 8 }}>
        {packed
          .filter((p) => p.lane < 40)
          .map((p) => (
            <button
              key={p.v.jobId}
              onClick={() => onJob?.(p.v)}
              title={`Job #${p.v.jobId}: ${p.v.name}\n${p.v.status.toLowerCase()}, ${ms(p.end - p.start)}, ${count(p.v.numTasks)} tasks`}
              className="absolute rounded-[3px] hover:brightness-125 focus-visible:outline-2"
              style={{
                left: `${((p.start - t0) / span) * 100}%`,
                width: `max(2px, ${((p.end - p.start) / span) * 100}%)`,
                top: 4 + p.lane * (rowH + 3),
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
  { key: "deser", label: "Deserialize & serialize", color: "var(--color-faint)" },
  { key: "other", label: "Other (I/O, waiting, off-CPU)", color: "var(--color-steel-3)" },
];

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
  const cpuOnly = Math.max(0, cpu - gc);
  const known = cpuOnly + gc + fetch + write + deser;
  const parts: Record<string, number> = { cpu: cpuOnly, gc, fetch, write, deser, other: Math.max(0, run - known) };
  return { total: Math.max(run, known), parts };
}

function TimeBreakdown({ stages }: { stages: StageRow[] }) {
  const { total, parts } = timeParts(stages);
  if (total <= 0) return <p className="text-mist text-[13px]">No task time recorded yet.</p>;
  return (
    <div>
      <div className="h-6 rounded-lg overflow-hidden flex" role="img" aria-label="Task time by activity">
        {TIME_PARTS.map((p) =>
          parts[p.key] > 0 ? <span key={p.key} title={`${p.label}: ${ms(parts[p.key])} (${((parts[p.key] / total) * 100).toFixed(1)}%)`} style={{ width: `${(parts[p.key] / total) * 100}%`, background: p.color }} /> : null,
        )}
      </div>
      <ul className="flex flex-wrap gap-x-6 gap-y-1.5 mt-3 text-[12.5px]">
        {TIME_PARTS.map((p) => (
          <li key={p.key} className="flex items-center gap-2">
            <span className="w-2.5 h-2.5 rounded-sm" style={{ background: p.color }} aria-hidden />
            <span>{p.label}</span>
            <span className="text-mist num">
              {ms(parts[p.key])} ({((parts[p.key] / total) * 100).toFixed(parts[p.key] / total < 0.1 ? 1 : 0)}%)
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function Bars({ rows, format, color = "var(--color-heat-3)", onRow }: { rows: { key: string; label: ReactNode; value: number; title?: string }[]; format: (v: number) => string; color?: string; onRow?: (k: string) => void }) {
  const max = Math.max(1, ...rows.map((r) => r.value));
  return (
    <ul className="space-y-2">
      {rows.map((r) => (
        <li key={r.key}>
          <button onClick={() => onRow?.(r.key)} className="w-full grid grid-cols-[minmax(0,1.4fr)_minmax(0,1.8fr)_74px] items-center gap-3 text-left group">
            <span className="truncate text-[12.5px] group-hover:underline decoration-steel-3 underline-offset-4" title={r.title}>
              {r.label}
            </span>
            <span className="h-3 bg-steel-1 rounded-full overflow-hidden">
              <span className="block h-full rounded-full" style={{ width: `${(r.value / max) * 100}%`, background: color }} />
            </span>
            <span className="text-right num text-[12.5px] font-medium">{format(r.value)}</span>
          </button>
        </li>
      ))}
    </ul>
  );
}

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
        <span className="text-[12px] text-mist num w-12 shrink-0 -mb-1">max {max}</span>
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
  if (js.length === 0) return <Empty title="No jobs yet">This engine has not executed a job yet.</Empty>;

  const times = js.flatMap((j) => [sparkDate(j.submissionTime), sparkDate(j.completionTime)]).filter((t) => !isNaN(t));
  const t0 = Math.min(...times);
  const t1 = Math.max(...times, js.some((j) => j.status === "RUNNING") ? Date.now() : -Infinity);
  const by = (st: string) => js.filter((j) => j.status === st).length;
  const sum = (f: (s: StageRow) => number) => ss.reduce((a, s) => a + (f(s) || 0), 0);
  const slow = [...ss].sort((a, b) => b.executorRunTime - a.executorRunTime).slice(0, 10);
  const spill = sum((s) => s.diskBytesSpilled);

  return (
    <div>
      <Section
        title="Jobs over time"
        aside={
          <span>
            {count(js.length)} jobs: <span className="text-ok">{count(by("SUCCEEDED"))} succeeded</span>
            {by("FAILED") > 0 && <span className="text-fail">, {count(by("FAILED"))} failed</span>}
            {by("RUNNING") > 0 && <span className="text-run">, {count(by("RUNNING"))} running</span>}
            {" · "}
            <button onClick={onJobs} className="text-cool hover:underline font-medium">
              View all jobs →
            </button>
          </span>
        }
      >
        <JobsGantt jobs={js} t0={t0} t1={t1} onJob={onJobs} />
      </Section>

      <Section title="Where task time went" aside={`${ms(sum((s) => s.executorRunTime))} total executor run time`}>
        <TimeBreakdown stages={ss} />
      </Section>

      <div className="grid lg:grid-cols-2 gap-5">
        <Section title="Top 10 heaviest stages">
          <Bars
            rows={slow.map((s) => ({
              key: `${s.stageId}.${s.attemptId}`,
              title: s.name,
              label: (
                <>
                  <span className="num font-semibold mr-2">Stage #{s.stageId}{s.attemptId ? `.${s.attemptId}` : ""}</span>
                  <span className="text-mist">{s.name.replace(/ at .*\//, " at …/")}</span>
                </>
              ),
              value: s.executorRunTime,
            }))}
            format={ms}
            onRow={onStage}
          />
        </Section>
        <Section title="Data moved & spill">
          <dl className="grid grid-cols-2 gap-4">
            {[
              ["Input read", sum((s) => s.inputBytes)],
              ["Output written", sum((s) => s.outputBytes)],
              ["Shuffle read", sum((s) => s.shuffleReadBytes)],
              ["Shuffle written", sum((s) => s.shuffleWriteBytes)],
            ].map(([k, v]) => (
              <div key={k as string} className="rounded-lg bg-steel-1/75 border border-steel-2/70 px-3.5 py-2.5">
                <dt className="text-[11.5px] text-mist">{k}</dt>
                <dd className="text-[20px] font-semibold num leading-tight mt-0.5">{bytes(v as number)}</dd>
              </div>
            ))}
            <div className="col-span-2 text-[12.5px] pt-1">
              {spill > 0 ? (
                <span className="text-fail font-medium">
                  {bytes(spill)} spilled to disk ({bytes(sum((s) => s.memoryBytesSpilled))} in memory) across {count(ss.filter((s) => s.diskBytesSpilled > 0).length)} stages
                </span>
              ) : (
                <span className="text-mist">Zero disk spill recorded.</span>
              )}
            </div>
          </dl>
        </Section>
      </div>

      {execs.data && execs.data.length > 1 && (
        <Section title="Executor pool over time" aside={`${count(execs.data.filter((e) => e.id !== "driver").length)} executors · ${count(execs.data.filter((e) => e.id !== "driver").reduce((a, e) => a + e.totalCores, 0))} cores total`}>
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
  const [search, setSearch] = useState("");
  const [showTimeline, setShowTimeline] = useState(false);
  const [limit, setLimit] = useState(100);

  if (jobs.error) return <ErrorNote error={jobs.error} />;
  if (!jobs.data) return <Loading what="jobs" />;
  const js = jobs.data;
  const times = js.flatMap((j) => [sparkDate(j.submissionTime), sparkDate(j.completionTime)]).filter((t) => !isNaN(t));
  const t0 = Math.min(...times);
  const t1 = Math.max(...times, js.some((j) => j.status === "RUNNING") ? Date.now() : -Infinity);

  const q = search.trim().toLowerCase();
  const shown = js.filter((j) => {
    if (status && j.status !== status) return false;
    if (!q) return true;
    return String(j.jobId).includes(q) || (j.description ?? j.name).toLowerCase().includes(q) || (j.jobGroup ?? "").toLowerCase().includes(q);
  });
  const counts = ["RUNNING", "SUCCEEDED", "FAILED"].map((s) => [s, js.filter((j) => j.status === s).length] as const).filter(([, n]) => n > 0);

  return (
    <div>
      {js.length > 0 && (
        <Section
          title="Job & task timeline"
          aside={
            <button onClick={() => setShowTimeline((v) => !v)} className="text-cool hover:underline font-medium">
              {showTimeline ? "Switch to jobs Gantt" : "Switch to task timeline"}
            </button>
          }
        >
          {showTimeline ? timeline : <JobsGantt jobs={js} t0={t0} t1={t1} />}
        </Section>
      )}

      <div className="flex flex-wrap items-center justify-between gap-2 mb-3 text-[12.5px]">
        <div className="flex flex-wrap items-center gap-1.5" role="radiogroup" aria-label="Filter jobs by status">
          {[["", "All", js.length] as const, ...counts.map(([s, n]) => [s, s[0] + s.slice(1).toLowerCase(), n] as const)].map(([s, label, n]) => (
            <button
              key={s}
              role="radio"
              aria-checked={status === s}
              onClick={() => {
                setStatus(s);
                setLimit(100);
              }}
              className={`px-3 py-1 rounded-full border transition-colors ${
                status === s ? "border-ink bg-steel-2 text-ink font-medium" : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              {label} <span className="text-mist num">({count(n)})</span>
            </button>
          ))}
        </div>
        <SearchInput
          type="text"
          value={search}
          onCommit={(text) => {
            setSearch(text);
            setLimit(100);
          }}
          placeholder="Filter by job ID, description, group…"
          className="w-64 px-2.5 py-1 text-[12.5px] rounded-lg border border-steel-2 bg-steel-0 text-ink placeholder:text-faint"
        />
      </div>

      <div className="card overflow-x-auto">
        <table className="grid-table">
          <thead>
            <tr>
              <th>Job</th>
              <th>Description & Stages</th>
              <th>Submitted</th>
              <th className="r">Duration</th>
              <th>Stages</th>
              <th>Tasks</th>
            </tr>
          </thead>
          <tbody>
            {shown.slice(0, limit).map((j) => {
              const s = sparkDate(j.submissionTime);
              const e = sparkDate(j.completionTime);
              return (
                <tr key={j.jobId}>
                  <td className="num whitespace-nowrap font-medium">
                    #{j.jobId}
                    {j.status !== "SUCCEEDED" && (
                      <span className="ml-2 text-[11px] font-semibold" style={{ color: STATUS_COLOR[j.status] }}>
                        {j.status}
                      </span>
                    )}
                    {j.jobGroup && <div className="text-[11px] text-mist truncate max-w-[140px]">{j.jobGroup}</div>}
                  </td>
                  <td className="max-w-[440px]">
                    <div className="truncate text-[13px]" title={j.description ?? j.name}>
                      {j.description ?? j.name}
                    </div>
                    <div className="text-[11.5px] text-mist mt-0.5 flex flex-wrap gap-1">
                      {j.stageIds.slice(0, 10).map((sid) => (
                        <button
                          key={sid}
                          onClick={() => onStage(`${sid}.0`)}
                          className="px-1.5 py-0.2 rounded bg-steel-1 border border-steel-2 hover:border-cool text-cool code text-[11px]"
                        >
                          #{sid}
                        </button>
                      ))}
                      {j.stageIds.length > 10 && <span className="text-mist">+{j.stageIds.length - 10}</span>}
                    </div>
                  </td>
                  <td className="num text-mist text-[12.5px] whitespace-nowrap">{isNaN(s) ? "" : new Date(s).toLocaleString()}</td>
                  <td className="r num whitespace-nowrap font-medium">{isNaN(s) ? "" : ms((isNaN(e) ? Date.now() : e) - s)}</td>
                  <td>
                    <Progress
                      done={j.numCompletedStages}
                      failed={j.numFailedStages}
                      running={j.numActiveStages}
                      skipped={j.numSkippedStages}
                      total={
                        j.numCompletedStages +
                        j.numFailedStages +
                        j.numActiveStages +
                        j.numSkippedStages +
                        Math.max(0, j.stageIds.length - (j.numCompletedStages + j.numFailedStages + j.numActiveStages + j.numSkippedStages))
                      }
                    />
                  </td>
                  <td>
                    <Progress done={j.numCompletedTasks} failed={j.numFailedTasks} running={j.numActiveTasks} skipped={j.numSkippedTasks} total={j.numTasks} />
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {shown.length > limit && (
          <div className="px-4 py-3 border-t border-steel-2 bg-steel-1 flex items-center justify-between text-[12.5px]">
            <span className="text-mist num">Showing {limit} of {count(shown.length)} jobs</span>
            <div className="flex gap-2">
              <button type="button" onClick={() => setLimit((n) => n + 100)} className="px-3 py-1 rounded-md border border-steel-2 bg-steel-0 text-ink hover:border-cool">
                Load 100 more
              </button>
              <button type="button" onClick={() => setLimit(shown.length)} className="px-3 py-1 rounded-md text-mist hover:text-ink">
                Show all
              </button>
            </div>
          </div>
        )}
      </div>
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

type SparkPreset = "all" | "comet" | "sql" | "memory" | "shuffle" | "executor";

const SPARK_PRESETS: { id: SparkPreset; label: string; match: (k: string) => boolean }[] = [
  { id: "all", label: "All Spark", match: () => true },
  { id: "comet", label: "Comet", match: (k) => k.toLowerCase().includes("comet") },
  { id: "sql", label: "SQL / AQE", match: (k) => k.startsWith("spark.sql.") },
  { id: "memory", label: "Memory & GC", match: (k) => k.includes("memory") || k.includes("Memory") || k.includes("GC") || k.includes("JavaOptions") },
  { id: "shuffle", label: "Shuffle & I/O", match: (k) => k.includes("shuffle") || k.includes("io.") || k.includes("parquet") || k.includes("iceberg") },
  { id: "executor", label: "Executors & Alloc", match: (k) => k.startsWith("spark.executor.") || k.startsWith("spark.dynamicAllocation.") || k.startsWith("spark.driver.") },
];

export function EnvironmentTab({ id, attempt }: { id: string; attempt: string | null }) {
  const env = useLoad(() => v1<Env>(id, attempt, "environment"), [id, attempt]);
  const [part, setPart] = useState<"spark" | "hadoop" | "system" | "classpath">("spark");
  const [preset, setPreset] = useState<SparkPreset>("all");
  const [q, setQ] = useState("");
  const [limit, setLimit] = useState(150);

  if (env.error) return <ErrorNote error={env.error} />;
  if (!env.data) return <Loading what="the environment" />;
  const e = env.data;
  const baseRows = { spark: e.sparkProperties, hadoop: e.hadoopProperties, system: e.systemProperties, classpath: e.classpathEntries }[part] ?? [];
  const presetMatcher = SPARK_PRESETS.find((p) => p.id === preset)?.match ?? (() => true);
  const ql = q.trim().toLowerCase();
  const shown = baseRows.filter(([k, v]) => {
    if (part === "spark" && !presetMatcher(k)) return false;
    if (!ql) return true;
    return k.toLowerCase().includes(ql) || v.toLowerCase().includes(ql);
  });

  const sparkSubmitSnippet =
    part === "spark" && shown.length > 0
      ? shown.map(([k, v]) => `--conf ${k}=${/\s/.test(v) ? `"${v}"` : v}`).join(" \\\n  ")
      : "";

  return (
    <div className="space-y-4">
      <dl className="grid grid-cols-2 md:grid-cols-4 gap-3">
        {Object.entries(e.runtime).map(([k, v]) => (
          <div key={k} className="card px-3.5 py-2.5">
            <dt className="text-[11px] text-mist">{k.replace(/([A-Z])/g, " $1").replace(/^./, (c) => c.toUpperCase())}</dt>
            <dd className="code text-[12.5px] font-medium truncate mt-0.5" title={v}>
              {v}
            </dd>
          </div>
        ))}
      </dl>

      <div className="flex flex-wrap items-center gap-2">
        {(
          [
            ["spark", "Spark properties", e.sparkProperties.length],
            ["hadoop", "Hadoop", e.hadoopProperties.length],
            ["system", "System", e.systemProperties.length],
            ["classpath", "Classpath", e.classpathEntries.length],
          ] as const
        ).map(([k, label, n]) => (
          <button
            key={k}
            onClick={() => {
              setPart(k);
              setLimit(150);
            }}
            aria-pressed={part === k}
            className={`px-3 py-1 rounded-full text-[12.5px] border transition-colors ${
              part === k ? "border-ink bg-steel-2 text-ink font-medium" : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
            }`}
          >
            {label} <span className="text-mist num">({count(n)})</span>
          </button>
        ))}

        <div className="ml-auto flex flex-wrap items-center gap-2">
          {sparkSubmitSnippet && (
            <CopyButton text={sparkSubmitSnippet} label={`Copy ${shown.length} --conf`} copiedLabel="Copied flags" />
          )}
          <SearchInput
            value={q}
            onCommit={(text) => {
              setQ(text);
              setLimit(150);
            }}
            placeholder="Filter by key or value…"
            aria-label="Filter properties"
            className="w-64 h-8 bg-steel-0 border border-steel-3 rounded-lg px-3 text-[12.5px] placeholder:text-mist/70"
          />
        </div>
      </div>

      {part === "spark" && (
        <div className="flex flex-wrap items-center gap-1.5 text-[11.5px]">
          {SPARK_PRESETS.map((pr) => {
            const n = e.sparkProperties.filter(([k]) => pr.match(k)).length;
            if (pr.id !== "all" && n === 0) return null;
            return (
              <button
                key={pr.id}
                type="button"
                onClick={() => {
                  setPreset(pr.id);
                  setLimit(150);
                }}
                className={`px-2.5 py-0.5 rounded-full border transition-colors ${
                  preset === pr.id ? "border-cool bg-[var(--color-tint-cool)] text-cool font-medium" : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
                }`}
              >
                {pr.label} ({n})
              </button>
            );
          })}
        </div>
      )}

      {shown.length === 0 ? (
        <Empty title="Nothing matches">No {part} entries match the active filters.</Empty>
      ) : (
        <div className="card overflow-x-auto">
          <table className="grid-table">
            <thead>
              <tr>
                <th className="w-[40%]">{part === "classpath" ? "Resource" : "Property"}</th>
                <th>{part === "classpath" ? "Source" : "Value"}</th>
                <th className="w-16" aria-label="Copy" />
              </tr>
            </thead>
            <tbody>
              {shown.slice(0, limit).map(([k, v]) => (
                <tr key={k} className="group">
                  <td className="code text-[12px] font-medium break-all">{k}</td>
                  <td className="code text-[12px] break-all text-mist">{v}</td>
                  <td className="r">
                    <CopyButton text={`${k}=${v}`} label="Copy" copiedLabel="✓" className="opacity-0 group-hover:opacity-100 py-0 px-1.5 text-[10.5px]" />
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {shown.length > limit && (
            <div className="px-4 py-3 border-t border-steel-2 bg-steel-1 flex items-center justify-between text-[12.5px]">
              <span className="text-mist num">Showing {limit} of {count(shown.length)} entries</span>
              <button type="button" onClick={() => setLimit((n) => n + 200)} className="px-3 py-1 rounded-md border border-steel-2 bg-steel-0 text-ink hover:border-cool">
                Load 200 more
              </button>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
