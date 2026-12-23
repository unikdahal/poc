import { engineEvents } from "../queries";
import { SearchInput } from "../components/SearchInput";
import { useEffect, useMemo, useState } from "react";
import { api, appBase, type Diagnostics, type Finding, type StreamingQuery, type TimelineData } from "../api";
import { bytes, categoryName, count, engineName, heat, ms, pct, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate, withBase } from "../router";
import { Attention } from "../components/Attention";
import { BurnStrip } from "../components/BurnStrip";
import { CometTab } from "../components/CometTab";
import { Timeline } from "../components/Timeline";
import { CopyButton, Empty, ErrorNote, Link, Loading, SeverityMark, Stat, Tabs } from "../components/ui";
import { EnvironmentTab, JobsTable, OverviewTab } from "./AppSpark";

type Tab = "overview" | "jobs" | "diagnosis" | "comet" | "streaming" | "stages" | "executors" | "environment" | "cost";

// Spark UI tab paths map onto Ember's views so existing links keep working.
const FROM_PATH: Record<string, Tab> = {
  "": "overview",
  overview: "overview",
  diagnosis: "diagnosis",
  jobs: "jobs",
  timeline: "jobs",
  environment: "environment",
  SQL: "overview",
  sql: "overview",
  queries: "overview",
  comet: "comet",
  Comet: "comet",
  // Spark's Structured Streaming tab
  StreamingQuery: "streaming",
  streaming: "streaming",
  stages: "stages",
  executors: "executors",
  cost: "cost",
};
const TO_PATH: Record<Tab, string> = {
  overview: "overview",
  jobs: "jobs",
  diagnosis: "diagnosis",
  comet: "comet",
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
  const summary = useLoad(() => api.summary(id, attempt), [id, attempt]);
  const showStats = tab === "overview" || tab === "diagnosis";
  const needsReport = showStats || tab === "cost";
  const diag = useLoad(() => needsReport ? api.diagnostics(id, attempt) : Promise.resolve(null), [id, attempt, needsReport]);
  const util = useLoad(() => showStats ? api.utilization(id, attempt) : Promise.resolve(null), [id, attempt, showStats]);
  const running = Boolean(summary.data && !summary.data.attempt.completed && !summary.data.incomplete);
  const [focusStage, setFocusStage] = useState<string | null>(() => new URLSearchParams(location.search).get("stage"));

  const setTab = (t: Tab) => navigate(`/history/${appBase(id, attempt)}/${TO_PATH[t] ? TO_PATH[t] + "/" : ""}`, true);
  const openStage = (s: string) => {
    setFocusStage(s);
    navigate(`/history/${appBase(id, attempt)}/stages/?stage=${s}`);
  };
  const openJobs = (job?: number) => navigate(`/history/${appBase(id, attempt)}/jobs/${job != null ? `?job=${job}` : ""}`);

  if (summary.error) return <ErrorNote error={summary.error} />;
  if (!summary.data) return <Loading what="the run (replaying its event log the first time)" />;
  const s = summary.data;
  const d = diag.data;
  const t = d?.totals ?? {};
  const findings = d?.findings ?? [];

  return (
    <div className="max-w-[1440px] mx-auto">
      <header className="mb-5">
        <div className="flex flex-wrap items-center justify-between gap-2 text-mist text-[12.5px] mb-1.5">
          <div className="flex items-center gap-1.5 min-w-0">
            <Link to="/engines" className="hover:text-ink">
              Engines
            </Link>
            <span aria-hidden>/</span>
            <span className="code truncate">{s.id}</span>
            {s.attempt.attempt_id && <span>/ attempt {s.attempt.attempt_id}</span>}
          </div>
          <div className="flex flex-wrap items-center gap-1.5">
            <Link
              to={`/?app=${encodeURIComponent(s.id)}`}
              className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-steel-3 text-[12px] text-ink font-medium transition-colors"
              title="Search full SQL query stream for this engine"
            >
              Query history →
            </Link>
            <button className="control" onClick={() => location.reload()}>Refresh</button>
            <CopyButton text={s.id} label="Copy ID" copiedLabel="Copied ID" />
          </div>
        </div>

        <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
          <h1 className="text-[26px] font-semibold tracking-tight leading-tight break-words" title={s.name}>{engineName(s.name)}</h1>
          {running ? (
            <span className="inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full bg-[var(--color-tint-cool)] text-run text-[11.5px] font-semibold">
              <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />
              RUNNING
            </span>
          ) : s.incomplete ? (
            <span className="px-2.5 py-0.5 rounded-full bg-steel-2 text-mist text-[11.5px] font-semibold" title="No SparkListenerApplicationEnd event in log">
              ENDED ABRUPTLY
            </span>
          ) : (
            <span className="px-2.5 py-0.5 rounded-full bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)] text-[11.5px] font-semibold">
              COMPLETED
            </span>
          )}
          <span className="px-2 py-0.5 rounded-md bg-steel-0 border border-steel-2 text-[11.5px] text-mist code">
            Spark {s.attempt.app_spark_version}
          </span>
          <Link className="control" to={engineEvents(id, attempt ?? s.attempt.attempt_id, running ? Date.now() : s.window.end)}>Trace Spark events</Link>
          {s.comet && (
            <button
              type="button"
              onClick={() => setTab("comet")}
              className="px-2 py-0.5 rounded-md bg-emerald-500/12 border border-emerald-500/30 text-emerald-700 dark:text-emerald-300 text-[11.5px] font-semibold hover:bg-emerald-500/20"
            >
              DataFusion Comet
            </button>
          )}
        </div>
        <div className="text-[13px] text-mist mt-1">
          by <span className="text-ink font-medium">{s.attempt.spark_user}</span> · started {when(s.attempt.start_time)}
        </div>
      </header>

      {showStats && d && <section className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-3 mb-5">
        <Stat
          label={running ? "Engine uptime" : "Duration"}
          value={ms(running ? Math.max(t.duration_ms ?? 0, Date.now() - s.attempt.start_time) : (t.duration_ms ?? s.window.end - s.window.start))}
          sub={running ? `running · ${s.counts.executors} executors` : `loaded via ${s.source}`}
          tone={running ? "ok" : "default"}
        />
        <Stat
          label="SQL Queries"
          value={count(s.counts.sqlExecutions)}
          sub={`${count(s.counts.jobs)} jobs · ${count(s.counts.stages)} stages`}
        />
        <Stat
          label="Estimated cost"
          value={usd(d?.cost.total_usd)}
          sub={d ? `${d.cost.core_hours < 10 ? d.cost.core_hours.toFixed(2) : d.cost.core_hours.toFixed(0)} core-hrs` : undefined}
          hint={d?.cost.assumptions.join("\n")}
        />
        <Stat
          label="Idle core time"
          value={pct(d?.utilization.idle_fraction)}
          tone={(d?.utilization.idle_fraction ?? 0) > 0.5 ? "warn" : "default"}
        />
        <Stat
          label="Tasks"
          value={count(t.tasks)}
          sub={t.failed_tasks ? `${count(t.failed_tasks)} failed` : "0 failed"}
          tone={t.failed_tasks ? "fail" : "default"}
        />
        <Stat
          label="I/O & Spill"
          value={bytes(t.input_bytes)}
          sub={t.spill_bytes ? `${bytes(t.spill_bytes)} spilled` : t.shuffle_read_bytes ? `${bytes(t.shuffle_read_bytes)} shuf` : "no disk spill"}
          tone={t.spill_bytes ? "warn" : "default"}
        />
      </section>}

      {showStats && util.data && util.data.series.length > 1 && (
        <details className="card px-4 py-2.5 mb-5" open={tab === "overview" || tab === "diagnosis"}>
          <summary className="cursor-pointer flex items-center justify-between text-[12.5px] font-medium text-ink select-none">
            <span>Cluster Core Utilization ({pct(1 - (util.data.summary.idle_fraction ?? 0))} busy · {ms(util.data.summary.app_end_ms - util.data.summary.app_start_ms)} span)</span>
            <span className="text-[11.5px] text-mist font-normal">Toggle timeline</span>
          </summary>
          <div className="pt-3">
            <BurnStrip data={util.data} />
            <div className="flex justify-between text-[11.5px] text-mist mt-1.5 num">
              <span>0s</span>
              <span>Cores in use (coloured) vs allocated (grey)</span>
              <span>{ms(util.data.summary.app_end_ms - util.data.summary.app_start_ms)}</span>
            </div>
          </div>
        </details>
      )}

      <Tabs<Tab>
        value={tab}
        onChange={setTab}
        tabs={[
          { id: "overview", label: "Overview" },
          { id: "diagnosis", label: "Health", badge: findings.length || undefined },
          { id: "stages", label: "Stages", badge: s.counts.stages },
          { id: "jobs", label: "Jobs" },
          ...(s.comet || tab === "comet" ? [{ id: "comet" as Tab, label: "Comet" }] : []),
          ...(s.counts.streamingQueries ? [{ id: "streaming" as Tab, label: "Streaming", badge: s.counts.streamingQueries }] : []),
          { id: "executors", label: "Executors", badge: s.counts.executors },
          { id: "cost", label: "Cost" },
          { id: "environment", label: "Environment" },
        ]}
      />
      <div className="pt-6">
        {tab === "diagnosis" && (diag.error ? <ErrorNote error={diag.error} /> : d ? <DiagnosisTab d={d} onStage={openStage} /> : <Loading what="diagnosis" />)}
        {tab === "overview" && <>
          <Attention id={id} attempt={s.attempt.attempt_id} start={s.window.start} end={running ? Date.now() : s.window.end} report={d}
            onStage={openStage} onHealth={() => setTab("diagnosis")} />
          <OverviewTab id={id} attempt={attempt} onStage={openStage} onJobs={openJobs} />
        </>}
        {tab === "jobs" && <JobsTable id={id} attempt={attempt} onStage={openStage} timeline={<TimelineTab id={id} attempt={attempt} onStage={openStage} />} />}
        {tab === "environment" && <EnvironmentTab id={id} attempt={attempt} />}
        {tab === "comet" && <CometTab id={id} attempt={attempt} />}
        {tab === "streaming" && <StreamingTab id={id} attempt={attempt} />}
        {tab === "stages" && <StagesTab id={id} attempt={attempt} focus={focusStage} />}
        {tab === "executors" && <ExecutorsTab id={id} attempt={attempt} />}
        {tab === "cost" && (diag.error ? <ErrorNote error={diag.error} /> : d ? <CostTab d={d} /> : <Loading what="cost" />)}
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

function DiagnosisTab({ d, onStage }: { d: Diagnostics; onStage: (s: string) => void }) {
  const [sevFilter, setSevFilter] = useState<string>("all");
  const tables = d.tables.filter((t) => t.read.length || t.written.length);
  const read = [...new Set(tables.flatMap((t) => t.read))];
  const written = [...new Set(tables.flatMap((t) => t.written))];
  const shown = sevFilter === "all" ? d.findings : d.findings.filter((f) => f.severity === sevFilter);

  return (
    <div className="grid lg:grid-cols-[minmax(0,1fr)_340px] gap-6 items-start">
      <div>
        {d.findings.length === 0 ? (
          <Empty title="Nothing stands out">
            None of the checks fired: no skewed stages, disk spill over 100 MiB, heavy GC, lost executors, small-file scans, idle cores, or missed
            broadcast joins.
          </Empty>
        ) : (
          <>
            <div className="flex flex-wrap items-center gap-1.5 mb-4 text-[12px]">
              {(["all", "CRITICAL", "WARN", "INFO"] as const).map((s) => {
                const n = s === "all" ? d.findings.length : d.findings.filter((f) => f.severity === s).length;
                if (s !== "all" && n === 0) return null;
                return (
                  <button
                    key={s}
                    type="button"
                    onClick={() => setSevFilter(s)}
                    className={`px-3 py-1 rounded-full border transition-colors ${
                      sevFilter === s
                        ? "border-ink bg-steel-2 text-ink font-medium"
                        : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
                    }`}
                  >
                    {s === "all" ? `All findings (${n})` : `${s.charAt(0) + s.slice(1).toLowerCase()} (${n})`}
                  </button>
                );
              })}
              <CopyButton
                label="Copy Markdown"
                copiedLabel="Copied report"
                className="ml-auto px-2.5 py-1 text-[12px]"
                text={[
                  `### Ember Diagnostics — \`${d.appId}\``,
                  `- **Cost**: ${usd(d.cost.total_usd)} · **Core-hours**: ${d.cost.core_hours.toFixed(1)} · **Idle cores**: ${pct(d.utilization.idle_fraction)}`,
                  `- **Findings shown**: ${shown.length} of ${d.findings.length}`,
                  ...shown.map(
                    (f) =>
                      `- **[${f.severity}] ${categoryName[f.category]}** — ${f.title}${f.estimated_savings_pct != null && f.estimated_savings_pct >= 1 ? ` (~${f.estimated_savings_pct.toFixed(0)}% saving)` : ""}\n  - *Recommendation*: ${f.recommendation}`,
                  ),
                ].join("\n")}
              />
            </div>
            <ol className="space-y-4">
              {shown.map((f) => (
                <li
                  key={f.id}
                  className="card p-4 border-l-4"
                  style={{
                    borderLeftColor: f.severity === "CRITICAL" ? "#d63c2f" : f.severity === "WARN" ? "#ea8a1f" : "#1f5fbf",
                  }}
                >
                  <div className="flex flex-wrap items-center gap-2 mb-1.5 text-[12px]">
                    <SeverityMark severity={f.severity} label />
                    <span className="px-2 py-0.5 rounded bg-steel-1 border border-steel-2 text-mist font-medium">
                      {categoryName[f.category]}
                    </span>
                    {f.estimated_savings_pct != null && f.estimated_savings_pct >= 1 && (
                      <span className="px-2 py-0.5 rounded bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)] num font-semibold">
                        up to {f.estimated_savings_pct.toFixed(0)}% saving
                      </span>
                    )}
                  </div>
                  <h3 className="text-[15.5px] font-semibold leading-snug">{f.title}</h3>
                  <Evidence f={f} />
                  <p className="text-[13.5px] text-ink/90 bg-steel-1 border border-steel-2 rounded-md px-3.5 py-2.5 leading-relaxed">
                    {f.recommendation}
                  </p>
                  <div className="mt-3 flex flex-wrap items-center gap-3 text-[12.5px]">
                    {f.stage_id != null && (
                      <button
                        className="px-2.5 py-1 rounded-md bg-[var(--color-tint-cool)] text-cool font-medium hover:underline"
                        onClick={() => onStage(`${f.stage_id}.${f.stage_attempt_id ?? 0}`)}
                      >
                        Open stage {f.stage_id} →
                      </button>
                    )}
                    <details className="text-mist ml-auto">
                      <summary className="cursor-pointer hover:text-ink text-[12px]">Raw evidence JSON</summary>
                      <div className="mt-2">
                        <CopyButton text={JSON.stringify(f.evidence, null, 2)} label="Copy JSON" className="mb-1.5" />
                        <pre className="code whitespace-pre-wrap bg-steel-1 border border-steel-2 rounded p-2.5 max-h-64 overflow-auto text-[11.5px]">
                          {JSON.stringify(f.evidence, null, 2)}
                        </pre>
                      </div>
                    </details>
                  </div>
                </li>
              ))}
            </ol>
          </>
        )}
        <p className="text-[12px] text-mist mt-6 max-w-[72ch]">{d.notes.join(" ")}</p>
      </div>

      <aside className="space-y-4 text-[13px]">
        {(read.length > 0 || written.length > 0) && (
          <section className="card p-4">
            <h2 className="font-semibold text-[14px] mb-2">Table lineage</h2>
            {read.length > 0 && (
              <div className="mb-3">
                <div className="text-[11px] font-semibold uppercase tracking-wide text-mist mb-1">Read ({read.length})</div>
                {read.map((t) => (
                  <Link key={t} to={`/tables/${encodeURIComponent(t)}`} className="block code text-[12px] break-all py-0.5 hover:text-cool">
                    {t}
                  </Link>
                ))}
              </div>
            )}
            {written.length > 0 && (
              <div>
                <div className="text-[11px] font-semibold uppercase tracking-wide text-mist mb-1">Written ({written.length})</div>
                {written.map((t) => (
                  <Link key={t} to={`/tables/${encodeURIComponent(t)}`} className="block code text-[12px] break-all py-0.5 text-[var(--color-heat-3)] hover:underline">
                    {t}
                  </Link>
                ))}
              </div>
            )}
          </section>
        )}

        {d.utilization.driver_gaps.length > 0 && d.utilization.driver_gaps[0][1] - d.utilization.driver_gaps[0][0] > 5000 && (
          <section className="card p-4">
            <h2 className="font-semibold text-[14px] mb-2">Longest driver-only gaps</h2>
            <ul className="num text-mist space-y-1 text-[12.5px]">
              {d.utilization.driver_gaps.slice(0, 3).map(([a, b]) => (
                <li key={a}>
                  <span className="text-ink font-medium">{ms(b - a)}</span> starting {ms(a - d.utilization.app_start_ms)} in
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

type StageSort = "stageId" | "duration" | "numTasks" | "inputBytes" | "shuffleReadBytes" | "shuffleWriteBytes" | "diskBytesSpilled" | "gcPct";

function StagesTab({ id, attempt, focus }: { id: string; attempt: string | null; focus: string | null }) {
  const st = useLoad(() => api.v1<StageRow[]>(`applications/${appBase(id, attempt)}/stages`), [id, attempt]);
  const [open, setOpen] = useState<string | null>(focus);
  const [filter, setFilter] = useState<"all" | "ran" | "failed" | "spilled">(focus ? "all" : "ran");
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState<{ key: StageSort; desc: boolean }>({ key: "stageId", desc: true });
  const [stageLimit, setStageLimit] = useState(100);

  const enriched = useMemo(
    () =>
      (st.data ?? []).map((s) => ({
        ...s,
        duration: parseSparkDate(s.completionTime) - parseSparkDate(s.firstTaskLaunchedTime),
        gcPct: s.executorRunTime ? s.jvmGcTime / s.executorRunTime : 0,
      })),
    [st.data],
  );

  const rows = useMemo(() => {
    const q = search.trim().toLowerCase();
    const list = enriched.filter((s) => {
      if (filter === "failed" && s.numFailedTasks === 0 && s.status !== "FAILED") return false;
      if (filter === "ran" && s.status === "SKIPPED") return false;
      if (filter === "spilled" && s.diskBytesSpilled === 0) return false;
      if (!q) return true;
      return String(s.stageId).includes(q) || s.name.toLowerCase().includes(q);
    });
    list.sort((a, b) => {
      const av = Number.isFinite(a[sort.key]) ? a[sort.key] : -1;
      const bv = Number.isFinite(b[sort.key]) ? b[sort.key] : -1;
      return sort.desc ? bv - av : av - bv;
    });
    return list;
  }, [enriched, filter, search, sort]);

  useEffect(() => {
    if (!focus || !st.data) return;
    setOpen(focus);
    const frame = requestAnimationFrame(() => document.getElementById(`stage-${focus}`)?.scrollIntoView({ block: "center" }));
    return () => cancelAnimationFrame(frame);
  }, [focus, st.data]);

  // A deep link should not mount thousands of preceding stage rows.
  const displayed = rows.slice(0, stageLimit);
  if (focus && !displayed.some(s => `${s.stageId}.${s.attemptId}` === focus)) {
    const pinned = rows.find(s => `${s.stageId}.${s.attemptId}` === focus);
    if (pinned) displayed.unshift(pinned);
  }
  const failedCount = enriched.filter((s) => s.numFailedTasks > 0 || s.status === "FAILED").length;
  const skippedCount = enriched.filter((s) => s.status === "SKIPPED").length;
  const spilledCount = enriched.filter((s) => s.diskBytesSpilled > 0).length;
  const maxDur = enriched.reduce((max, r) => Number.isFinite(r.duration) ? Math.max(max, r.duration) : max, 1);

  if (st.error) return <ErrorNote error={st.error} />;
  if (!st.data) return <Loading what="stages" />;

  const th = (key: StageSort, label: string, right = false) => (
    <th className={right ? "r" : ""}>
      <button onClick={() => setSort((s) => ({ key, desc: s.key === key ? !s.desc : true }))} className="hover:text-ink">
        {label}
        {sort.key === key && <span aria-hidden>{sort.desc ? " ↓" : " ↑"}</span>}
      </button>
    </th>
  );

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12.5px]">
        <div className="flex flex-wrap items-center gap-1.5">
          {(
            [
              ["all", `All (${enriched.length})`],
              ["ran", `Ran (${enriched.length - skippedCount})`],
              ["failed", `Failed (${failedCount})`],
              ["spilled", `Spilled (${spilledCount})`],
            ] as const
          ).map(([k, label]) => (
            <button
              key={k}
              type="button"
              onClick={() => setFilter(k)}
              className={`px-3 py-1 rounded-full border transition-colors ${
                filter === k
                  ? "border-ink bg-steel-2 text-ink font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              {label}
            </button>
          ))}
        </div>
        <div className="flex items-center gap-2">
          <SearchInput
            type="text"
            value={search}
            onCommit={setSearch}
            placeholder="Filter by stage ID or description…"
            className="w-64 px-2.5 py-1 text-[12.5px] rounded-md border border-steel-2 bg-steel-0 text-ink placeholder:text-faint"
          />
          {rows.length > 0 && (
            <button
              type="button"
              onClick={() => {
                const esc = (v: unknown) => `"${String(v ?? "").replace(/"/g, '""')}"`;
                const header = ["stage_id", "attempt_id", "status", "tasks", "failed_tasks", "duration_ms", "input_bytes", "shuffle_read_bytes", "shuffle_write_bytes", "disk_spill_bytes", "gc_pct", "name"];
                const lines = [
                  header.join(","),
                  ...rows.map((s) =>
                    [s.stageId, s.attemptId, s.status, s.numTasks, s.numFailedTasks, s.duration, s.inputBytes, s.shuffleReadBytes, s.shuffleWriteBytes, s.diskBytesSpilled, (s.gcPct * 100).toFixed(1), s.name]
                      .map(esc)
                      .join(","),
                  ),
                ];
                const blob = new Blob([lines.join("\n")], { type: "text/csv;charset=utf-8" });
                const url = URL.createObjectURL(blob);
                const a = document.createElement("a");
                a.href = url;
                a.download = `stages-${id}.csv`;
                document.body.appendChild(a);
                a.click();
                a.remove();
                URL.revokeObjectURL(url);
              }}
              className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-ink"
              title="Export filtered stages as CSV"
            >
              CSV ↓
            </button>
          )}
        </div>
      </div>

      <div className="card overflow-x-auto">
        <table className="grid-table">
          <thead>
            <tr>
              {th("stageId", "Stage")}
              <th>Description</th>
              {th("numTasks", "Tasks", true)}
              {th("duration", "Duration", true)}
              {th("inputBytes", "Input", true)}
              {th("shuffleReadBytes", "Shuffle read", true)}
              {th("shuffleWriteBytes", "Shuffle write", true)}
              {th("diskBytesSpilled", "Spill", true)}
              {th("gcPct", "GC", true)}
            </tr>
          </thead>
          <tbody>
            {displayed.map((s) => {
              const key = `${s.stageId}.${s.attemptId}`;
              const isOpen = open === key;
              return [
                <tr key={key} id={`stage-${key}`} className="cursor-pointer" onClick={() => setOpen(isOpen ? null : key)} aria-expanded={isOpen}>
                  <td className="num whitespace-nowrap font-medium">
                    <span className="text-mist mr-1.5 text-[10px]">{isOpen ? "▼" : "▶"}</span>
                    {s.stageId}
                    {s.attemptId ? <span className="text-mist">.{s.attemptId}</span> : null}
                    {s.status !== "COMPLETE" && (
                      <span className={`ml-2 px-1.5 py-0.2 rounded text-[10.5px] font-semibold ${
                        s.status === "FAILED" ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]" : s.status === "ACTIVE" ? "bg-[var(--color-tint-cool)] text-run" : "bg-steel-2 text-mist"
                      }`}>
                        {s.status}
                      </span>
                    )}
                  </td>
                  <td className="max-w-[360px] truncate text-[13px]" title={s.name}>
                    {s.name}
                  </td>
                  <td className="r num">
                    {count(s.numTasks)}
                    {s.numFailedTasks > 0 && <span className="text-fail font-medium"> ({s.numFailedTasks} failed)</span>}
                  </td>
                  <td className="r num">
                    <div className="flex items-center justify-end gap-2">
                      <span
                        className="h-1.5 rounded-full"
                        style={{
                          width: Number.isFinite(s.duration) ? 4 + (56 * Math.max(0, s.duration)) / maxDur : 0,
                          background: Number.isFinite(s.duration) ? heat(0.25 + 0.75 * (Math.max(0, s.duration) / maxDur)) : undefined,
                        }}
                      />
                      {Number.isFinite(s.duration) ? ms(s.duration) : "–"}
                    </div>
                  </td>
                  <td className="r num text-mist">{s.inputBytes ? bytes(s.inputBytes) : "–"}</td>
                  <td className="r num text-mist">{s.shuffleReadBytes ? bytes(s.shuffleReadBytes) : "–"}</td>
                  <td className="r num text-mist">{s.shuffleWriteBytes ? bytes(s.shuffleWriteBytes) : "–"}</td>
                  <td className={`r num ${s.diskBytesSpilled ? "text-fail font-medium" : "text-mist"}`}>
                    {s.diskBytesSpilled ? bytes(s.diskBytesSpilled) : "–"}
                  </td>
                  <td className={`r num ${s.gcPct > 0.1 ? "text-[var(--color-heat-3)] font-medium" : "text-mist"}`}>
                    {s.executorRunTime ? pct(s.gcPct) : "–"}
                  </td>
                </tr>,
                isOpen && (
                  <tr key={key + "-d"}>
                    <td colSpan={9} className="bg-steel-1 p-4">
                      <StageDistribution id={id} attempt={attempt} stage={s.stageId} stageAttempt={s.attemptId} />
                    </td>
                  </tr>
                ),
              ];
            })}
          </tbody>
        </table>
        {rows.length > displayed.length && (
          <div className="px-4 py-3 border-t border-steel-2 bg-steel-1 flex items-center justify-between text-[12.5px]">
            <span className="text-mist num">Showing {displayed.length} of {count(rows.length)} stages</span>
            <div className="flex gap-2">
              <button
                type="button"
                onClick={() => setStageLimit((n) => n + 100)}
                className="px-3 py-1 rounded-md border border-steel-2 bg-steel-0 text-ink hover:border-cool"
              >
                Load 100 more
              </button>
              <button
                type="button"
                onClick={() => setStageLimit(rows.length)}
                className="px-3 py-1 rounded-md text-mist hover:text-ink"
              >
                Show all
              </button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}

function StageDistribution({ id, attempt, stage, stageAttempt }: { id: string; attempt: string | null; stage: number; stageAttempt: number }) {
  const d = useLoad(() => api.stageTasks(id, attempt, stage, stageAttempt), [id, attempt, stage, stageAttempt]);
  if (d.error) return <ErrorNote error={d.error} />;
  if (!d.data) return <Loading what="tasks" />;
  const { durations, retained, sample, p50, p95, p99, slowest } = d.data;
  if (!slowest.length || p50 == null) return <p className="text-mist py-3">No successful tasks retained for this stage.</p>;
  const max = slowest[0].durationMs;
  const skew = p50 > 0 ? max / p50 : null;
  const w = 900;
  const h = 110;
  const bw = w / durations.length;

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-x-6 gap-y-1.5 text-[12.5px] num">
        <span className="font-semibold">{count(retained)} retained successful tasks</span>
        {sample < retained && <span className="text-mist">Percentiles sampled from {count(sample)} tasks</span>}
        {durations.length < sample && <span className="text-mist">{count(durations.length)} duration bars</span>}
        <span className="text-mist">p50 {ms(p50)}</span>
        <span className="text-mist">p95 {ms(p95)}</span>
        <span className="text-mist">p99 {ms(p99)}</span>
        <span className="text-ink font-medium">max {ms(max)}</span>
        <span
          className={`px-2 py-0.5 rounded-full text-[11px] font-semibold ${
            (skew ?? 0) >= 3
              ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]"
              : "bg-steel-2 text-mist"
          }`}
        >
          {skew == null ? "Median is zero" : `${skew.toFixed(1)}× skew (max/p50)`}
        </span>
      </div>
      <div className="rounded-md border border-steel-2 bg-steel-0 p-2">
        <svg viewBox={`0 0 ${w} ${h}`} width="100%" height={h} preserveAspectRatio="none" role="img" aria-label="Task durations sorted, slowest on the right">
          {durations.map((duration, i) => {
            const bh = Math.max(2, (duration / Math.max(1, max)) * (h - 4));
            const r = duration / Math.max(1, p50);
            return (
              <rect
                key={i}
                x={i * bw}
                y={h - bh}
                width={Math.max(bw - (bw > 3 ? 1 : 0), 0.6)}
                height={bh}
                fill={heat(Math.min(1, 0.1 + Math.log2(Math.max(r, 1)) / 3.2))}
              >
                <title>{`${Math.round((i + 1) / durations.length * 100)}% · ${ms(duration)}`}</title>
              </rect>
            );
          })}
        </svg>
      </div>
      <div>
        <div className="text-[11.5px] font-semibold uppercase tracking-wide text-mist mb-1.5">Slowest retained tasks</div>
        <div className="card overflow-x-auto">
          <table className="grid-table text-[12px]">
            <thead>
              <tr>
                <th>Task ID</th>
                <th>Executor</th>
                <th className="r">Duration</th>
                <th className="r">Input</th>
                <th className="r">Shuffle read</th>
                <th className="r">Spill</th>
                <th className="r">GC</th>
              </tr>
            </thead>
            <tbody>
              {slowest.map((t) => (
                  <tr key={t.taskId}>
                    <td className="num font-medium">{t.taskId}</td>
                    <td className="code text-mist">{t.executorId}</td>
                    <td className="r num font-semibold text-[var(--color-heat-3)]">{ms(t.durationMs)}</td>
                    <td className="r num text-mist">{bytes(t.inputBytes)}</td>
                    <td className="r num text-mist">{bytes(t.shuffleReadBytes)}</td>
                    <td className={`r num ${t.spillBytes ? "text-fail font-medium" : "text-mist"}`}>
                      {bytes(t.spillBytes)}
                    </td>
                    <td className="r num text-mist">{ms(t.gcMs)}</td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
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

function StreamingTab({ id, attempt }: { id: string; attempt: string | null }) {
  const r = useLoad(() => api.streaming(id, attempt), [id, attempt]);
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

type ExecSort = "id" | "totalCores" | "totalTasks" | "failedTasks" | "totalDuration" | "gcRatio" | "totalInputBytes" | "totalShuffleRead";

function ExecutorsTab({ id, attempt }: { id: string; attempt: string | null }) {
  const ex = useLoad(() => api.v1<ExecRow[]>(`applications/${appBase(id, attempt)}/allexecutors`), [id, attempt]);
  const [filter, setFilter] = useState<"all" | "active" | "removed" | "failed">("all");
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState<{ key: ExecSort; desc: boolean }>({ key: "totalDuration", desc: true });
  const [execLimit, setExecLimit] = useState(100);
  if (ex.error) return <ErrorNote error={ex.error} />;
  if (!ex.data) return <Loading what="executors" />;

  const all = ex.data;
  const activeCount = all.filter((e) => e.isActive).length;
  const removedCount = all.length - activeCount;
  const failedExecs = all.filter((e) => e.failedTasks > 0).length;
  const totalCores = all.reduce((s, e) => s + e.totalCores, 0);
  const peakGc = Math.max(0, ...all.map((e) => (e.totalDuration ? e.totalGCTime / e.totalDuration : 0)));
  const maxDur = Math.max(1, ...all.map((e) => e.totalDuration));

  const q = search.trim().toLowerCase();
  const rows = all
    .filter((e) => {
      if (filter === "active" && !e.isActive) return false;
      if (filter === "removed" && e.isActive) return false;
      if (filter === "failed" && e.failedTasks === 0) return false;
      if (!q) return true;
      return e.id.toLowerCase().includes(q) || e.hostPort.toLowerCase().includes(q) || (e.removeReason?.toLowerCase().includes(q) ?? false);
    })
    .sort((a, b) => {
      const val = (e: ExecRow): number => {
        switch (sort.key) {
          case "id":
            return e.id === "driver" ? -1 : Number(e.id) || 0;
          case "gcRatio":
            return e.totalDuration ? e.totalGCTime / e.totalDuration : 0;
          default:
            return e[sort.key];
        }
      };
      return sort.desc ? val(b) - val(a) : val(a) - val(b);
    });

  const eth = (key: ExecSort, label: string, right = false) => (
    <th className={right ? "r" : ""}>
      <button onClick={() => setSort((s) => ({ key, desc: s.key === key ? !s.desc : true }))} className="hover:text-ink">
        {label}
        {sort.key === key && <span aria-hidden>{sort.desc ? " ↓" : " ↑"}</span>}
      </button>
    </th>
  );

  return (
    <div className="space-y-4">
      <section className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <Stat label="Executors" value={count(all.length)} sub={`${activeCount} active · ${removedCount} removed`} />
        <Stat label="Total cores" value={count(totalCores)} sub="across driver + executors" />
        <Stat
          label="Executors with failures"
          value={count(failedExecs)}
          tone={failedExecs > 0 ? "fail" : "default"}
        />
        <Stat
          label="Peak GC ratio"
          value={pct(peakGc)}
          tone={peakGc > 0.15 ? "fail" : peakGc > 0.08 ? "warn" : "default"}
        />
      </section>

      <div className="flex flex-wrap items-center justify-between gap-2 text-[12.5px]">
        <div className="flex flex-wrap items-center gap-1.5">
          {(
            [
              ["all", `All (${all.length})`],
              ["active", `Active (${activeCount})`],
              ["removed", `Removed (${removedCount})`],
              ["failed", `With failures (${failedExecs})`],
            ] as const
          ).map(([k, label]) => (
            <button
              key={k}
              type="button"
              onClick={() => setFilter(k)}
              className={`px-3 py-1 rounded-full border transition-colors ${
                filter === k
                  ? "border-ink bg-steel-2 text-ink font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              {label}
            </button>
          ))}
        </div>
        <SearchInput
          type="text"
          value={search}
          onCommit={setSearch}
          placeholder="Filter by ID, host, or removal reason…"
          className="w-64 px-2.5 py-1 text-[12.5px] rounded-md border border-steel-2 bg-steel-0 text-ink placeholder:text-faint"
        />
      </div>

      <div className="card overflow-x-auto">
        <table className="grid-table">
          <thead>
            <tr>
              {eth("id", "Executor")}
              <th>Host</th>
              {eth("totalCores", "Cores", true)}
              {eth("totalTasks", "Tasks", true)}
              {eth("totalDuration", "Task time", true)}
              {eth("gcRatio", "GC", true)}
              {eth("totalInputBytes", "Input", true)}
              {eth("totalShuffleRead", "Shuffle read", true)}
              <th>Removal reason</th>
            </tr>
          </thead>
          <tbody>
            {rows.slice(0, execLimit).map((e) => {
              const gcRatio = e.totalDuration ? e.totalGCTime / e.totalDuration : 0;
              const isOom = e.removeReason?.toLowerCase().match(/oom|memory|killed|sigkill|137|lost/) != null;
              return (
                <tr key={e.id}>
                  <td className="num whitespace-nowrap font-medium">
                    <span className="mr-2">{e.id}</span>
                    {e.isActive ? (
                      <span className="px-1.5 py-0.2 rounded bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)] text-[10.5px] font-semibold">
                        ACTIVE
                      </span>
                    ) : (
                      <span className="px-1.5 py-0.2 rounded bg-steel-2 text-mist text-[10.5px] font-medium">
                        REMOVED
                      </span>
                    )}
                  </td>
                  <td className="text-mist code text-[12px]">{e.hostPort}</td>
                  <td className="r num">{e.totalCores}</td>
                  <td className="r num">
                    {count(e.totalTasks)}
                    {e.failedTasks > 0 && <span className="text-fail font-medium"> ({e.failedTasks} failed)</span>}
                  </td>
                  <td className="r num">
                    <div className="flex items-center justify-end gap-2">
                      <span
                        className="h-1.5 rounded-full"
                        style={{
                          width: 4 + (56 * e.totalDuration) / maxDur,
                          background: heat(0.25 + 0.75 * (e.totalDuration / maxDur)),
                        }}
                      />
                      {ms(e.totalDuration)}
                    </div>
                  </td>
                  <td className={`r num ${gcRatio > 0.1 ? "text-[var(--color-heat-3)] font-medium" : "text-mist"}`}>
                    {e.totalDuration ? pct(gcRatio) : "–"}
                  </td>
                  <td className="r num text-mist">{bytes(e.totalInputBytes)}</td>
                  <td className="r num text-mist">{bytes(e.totalShuffleRead)}</td>
                  <td className="max-w-[320px] truncate text-[12px]" title={e.removeReason}>
                    {e.removeReason ? (
                      <span className={isOom ? "px-2 py-0.5 rounded bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] font-medium" : "text-mist"}>
                        {e.removeReason}
                      </span>
                    ) : (
                      <span className="text-faint">–</span>
                    )}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
        {rows.length > execLimit && (
          <div className="px-4 py-3 border-t border-steel-2 bg-steel-1 flex items-center justify-between text-[12.5px]">
            <span className="text-mist num">Showing {execLimit} of {count(rows.length)} executors</span>
            <div className="flex gap-2">
              <button type="button" onClick={() => setExecLimit((n) => n + 100)} className="px-3 py-1 rounded-md border border-steel-2 bg-steel-0 text-ink hover:border-cool">
                Load 100 more
              </button>
              <button type="button" onClick={() => setExecLimit(rows.length)} className="px-3 py-1 rounded-md text-mist hover:text-ink">
                Show all
              </button>
            </div>
          </div>
        )}
      </div>
    </div>
  );
}

// ---------------------------------------------------------------------- cost

function CostTab({ d }: { d: Diagnostics }) {
  const c = d.cost;
  const max = Math.max(0.0001, ...c.executors.map((e) => e.usd));
  const wastedUsd = c.total_usd * d.utilization.idle_fraction;
  return (
    <div className="grid lg:grid-cols-[minmax(0,1fr)_340px] gap-6 items-start">
      <div className="space-y-4">
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
          <Stat label="Estimated compute cost" value={usd(c.total_usd)} sub={`${c.core_hours.toFixed(2)} core-hrs · ${c.memory_gb_hours.toFixed(1)} GiB-hrs`} />
          <Stat
            label="Estimated idle waste"
            value={usd(wastedUsd)}
            sub={`${pct(d.utilization.idle_fraction)} of allocated core time idle`}
            tone={d.utilization.idle_fraction > 0.4 ? "warn" : "default"}
          />
          <Stat label="Pricing profile" value={c.profile.name} sub={`$${c.profile.vcpu_hour_usd}/vCPU-hr · $${c.profile.memory_gb_hour_usd}/GiB-hr`} />
        </div>
        <div className="card overflow-x-auto">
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
                    <td className="num font-medium">{e.executor_id}</td>
                    <td className="r num">{e.cores}</td>
                    <td className="r num">{e.memory_gb.toFixed(1)} GiB</td>
                    <td className="r num">{ms(e.hours * 3_600_000)}</td>
                    <td className="r num">
                      <div className="flex items-center justify-end gap-2">
                        <span
                          className="h-1.5 rounded-full"
                          style={{ width: 4 + (56 * e.usd) / max, background: heat(0.3 + 0.7 * (e.usd / max)) }}
                        />
                        {usd(e.usd)}
                      </div>
                    </td>
                  </tr>
                ))}
            </tbody>
          </table>
        </div>
      </div>
      <aside className="card p-4 text-[13px]">
        <h2 className="font-semibold text-[14px] mb-2">How this is estimated</h2>
        <ul className="space-y-1.5 text-mist list-disc pl-4">
          {c.assumptions.map((a) => (
            <li key={a}>{a}</li>
          ))}
        </ul>
        <p className="text-mist mt-4 text-[12px] leading-relaxed">
          Configure custom rates via <span className="code">ember.cost.vcpuHourUsd</span>,{" "}
          <span className="code">ember.cost.memoryGbHourUsd</span>, and <span className="code">ember.cost.spotDiscount</span>.
        </p>
      </aside>
    </div>
  );
}
