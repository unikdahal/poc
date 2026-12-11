import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { api, appBase, type AppSqlSlotRow, type Diagnostics, type Finding, type PlanGraph, type StreamingQuery, type TimelineData } from "../api";
import { bytes, categoryName, count, heat, ms, pct, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate, withBase } from "../router";
import { BurnStrip } from "../components/BurnStrip";
import { CometTab } from "../components/CometTab";
import { Timeline } from "../components/Timeline";
import { CopyButton, Empty, ErrorNote, Link, Loading, SeverityMark, Stat, Tabs } from "../components/ui";
import { SqlHighlight } from "../components/SqlHighlight";
import { clampWindow, makePresetWindow, TimeWindowPicker, type TimeWindow } from "../components/TimeWindowPicker";
import { EnvironmentTab, JobsTable, OverviewTab } from "./AppSpark";

// elkjs is large: load the plan view only when a query is opened
const QueryGraph = lazy(() => import("../components/QueryGraph").then((m) => ({ default: m.QueryGraph })));

type Tab = "overview" | "jobs" | "diagnosis" | "queries" | "comet" | "streaming" | "stages" | "executors" | "environment" | "cost";

// Spark UI tab paths map onto Ember's views so existing links keep working.
const FROM_PATH: Record<string, Tab> = {
  "": "queries",
  overview: "overview",
  diagnosis: "diagnosis",
  jobs: "jobs",
  timeline: "jobs",
  environment: "environment",
  SQL: "queries",
  sql: "queries",
  queries: "queries",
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
  queries: "SQL",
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
  return { id, attempt, tab: FROM_PATH[rest[0] ?? ""] ?? "queries" };
}

export function AppPage({ path }: { path: string }) {
  const { id, attempt, tab, classic } = parseAppPath(path);
  useEffect(() => {
    if (classic) window.location.replace(withBase(`/classic/history/${appBase(id, attempt)}/${classic}/`));
  }, [classic, id, attempt]);
  const [liveRate, setLiveRate] = useState<number>(10_000);
  const [summaryPoll, setSummaryPoll] = useState<number | undefined>(undefined);
  const summary = useLoad(() => api.summary(id, attempt), [id, attempt], summaryPoll);
  const running = Boolean(summary.data && !summary.data.attempt.completed && !summary.data.incomplete);
  const activePoll = running && liveRate > 0 ? liveRate : undefined;
  useEffect(() => {
    setSummaryPoll(activePoll);
  }, [activePoll]);
  const diag = useLoad(() => api.diagnostics(id, attempt), [id, attempt], activePoll);
  const util = useLoad(() => api.utilization(id, attempt), [id, attempt], activePoll);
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
            {running && (
              <div className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full border border-emerald-500/35 bg-emerald-500/10 text-[11.5px]">
                <span className={`w-1.5 h-1.5 rounded-full ${liveRate > 0 ? "bg-emerald-500 animate-pulse" : "bg-mist"}`} />
                <select
                  aria-label="Live auto-refresh interval"
                  value={liveRate}
                  onChange={(e) => setLiveRate(Number(e.target.value))}
                  className="bg-transparent text-emerald-700 dark:text-emerald-300 font-medium focus:outline-none cursor-pointer"
                >
                  <option value={5000}>Live · 5s</option>
                  <option value={10000}>Live · 10s</option>
                  <option value={30000}>Live · 30s</option>
                  <option value={0}>Live paused</option>
                </select>
              </div>
            )}
            <Link
              to={`/?app=${encodeURIComponent(s.id)}`}
              className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-steel-3 text-[12px] text-ink font-medium transition-colors"
              title="Search full SQL query stream for this engine"
            >
              Query Stream →
            </Link>
            <CopyButton text={s.id} label="Copy ID" copiedLabel="Copied ID" />
            <Link
              to={`/compare?target=${encodeURIComponent(s.id)}`}
              className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-steel-3 text-[12px] text-mist hover:text-ink transition-colors"
            >
              Compare
            </Link>

          </div>
        </div>

        <div className="flex flex-wrap items-center gap-x-3 gap-y-1.5">
          <h1 className="text-[26px] font-semibold tracking-tight leading-tight">{s.name}</h1>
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

      <section className="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-3 mb-5">
        <Stat
          label={running ? "Engine uptime" : "Duration"}
          value={ms(running ? Math.max(t.duration_ms ?? 0, Date.now() - s.attempt.start_time) : (t.duration_ms ?? s.window.end - s.window.start))}
          sub={running ? `live · ${s.counts.executors} executors` : `loaded via ${s.source}`}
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
      </section>

      {util.data && util.data.series.length > 1 && (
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
          { id: "queries", label: "SQL Queries", badge: s.counts.sqlExecutions || undefined },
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
        {tab === "diagnosis" && (diag.error ? <ErrorNote error={diag.error} /> : d ? <DiagnosisTab d={d} onStage={openStage} onQuery={openQuery} /> : <Loading what="diagnosis" />)}
        {tab === "overview" && <OverviewTab id={id} attempt={attempt} onStage={openStage} onJobs={() => setTab("jobs")} />}
        {tab === "jobs" && <JobsTable id={id} attempt={attempt} onStage={openStage} timeline={<TimelineTab id={id} attempt={attempt} onStage={openStage} />} />}
        {tab === "environment" && <EnvironmentTab id={id} attempt={attempt} />}
        {tab === "queries" && <QueriesTab id={id} attempt={attempt} focus={focusQuery} running={running} pollMs={activePoll} onStage={openStage} />}
        {tab === "comet" && <CometTab id={id} attempt={attempt} running={running} onQuery={openQuery} />}
        {tab === "streaming" && <StreamingTab id={id} attempt={attempt} running={running} />}
        {tab === "stages" && <StagesTab id={id} attempt={attempt} focus={focusStage} pollMs={activePoll} />}
        {tab === "executors" && <ExecutorsTab id={id} attempt={attempt} pollMs={activePoll} />}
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
                    borderLeftColor: f.severity === "CRITICAL" ? "#c8321e" : f.severity === "WARN" ? "#e3762d" : "#1f5fbf",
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
                    {f.sql_execution_id != null && (
                      <button
                        className="px-2.5 py-1 rounded-md bg-[var(--color-tint-cool)] text-cool font-medium hover:underline"
                        onClick={() => onQuery(f.sql_execution_id!)}
                      >
                        Open query {f.sql_execution_id} DAG →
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
        {d.previousRun && (
          <section className="card p-4">
            <div className="flex items-center justify-between gap-2 mb-2">
              <h2 className="font-semibold text-[14px]">Since previous run</h2>
              <Link
                to={`/compare?base=${encodeURIComponent(d.previousRun.appId)}&target=${encodeURIComponent(d.appId)}`}
                className="text-cool hover:underline text-[12px] font-medium"
              >
                Full diff →
              </Link>
            </div>
            <p className="text-mist text-[12px] code truncate mb-2.5" title={d.previousRun.appId}>
              vs {d.previousRun.appId}
            </p>
            <div className="flex flex-wrap gap-1.5 mb-2">
              {d.previousRun.metricDeltas
                .filter((m) => ["duration_ms", "cost_usd", "input_bytes", "spill_bytes"].includes(m.metric) && m.delta_pct != null && Math.abs(m.delta_pct) >= 5)
                .map((m) => (
                  <span
                    key={m.metric}
                    className={`px-2 py-0.5 rounded-md num text-[12px] font-medium ${
                      m.delta > 0
                        ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]"
                        : "bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)]"
                    }`}
                  >
                    {m.metric.replace(/_(ms|usd|bytes)$/, "").replace("_", " ")} {m.delta > 0 ? "+" : ""}
                    {m.delta_pct!.toFixed(0)}%
                  </span>
                ))}
            </div>
            {d.previousRun.configChanges.length > 0 ? (
              <ul className="mt-2 space-y-1 text-[11.5px]">
                {d.previousRun.configChanges.slice(0, 10).map((c) => (
                  <li key={c.key} className="code break-all bg-steel-1 rounded px-2 py-1">
                    {c.key}: <span className="text-mist">{c.base ?? "unset"}</span> → {c.target ?? "unset"}
                  </li>
                ))}
              </ul>
            ) : (
              <p className="text-mist text-[12px]">No configuration changes.</p>
            )}
          </section>
        )}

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

// ------------------------------------------------------------------- queries

type QueryStatusFilter = "all" | "running" | "failed" | "slow";
type QuerySortMode = "live" | "duration" | "oldest";

function QueryActivityStrip({
  rows,
  from,
  to,
  selectedId,
  onSelect,
}: {
  rows: AppSqlSlotRow[];
  from: number;
  to: number;
  selectedId: number | null;
  onSelect: (id: number) => void;
}) {
  const [hovered, setHovered] = useState<AppSqlSlotRow | null>(null);
  if (rows.length === 0) return null;
  const W = 1000;
  const H = 64;
  const span = Math.max(60_000, to - from);
  const maxD = Math.max(100, ...rows.map((r) => r.duration));
  const logMax = Math.log10(1 + maxD);

  const fmtClock = (t: number) =>
    new Date(t).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", hour12: false });

  return (
    <div className="card px-4 py-3 mb-4">
      <div className="flex flex-wrap items-center justify-between gap-2 text-[11.5px] text-mist mb-1.5 min-h-[18px]">
        {hovered ? (
          <div className="flex items-center gap-2 text-ink truncate">
            <span className="font-semibold num">Query #{hovered.id}</span>
            <span
              className={`px-1.5 py-0.2 rounded text-[10.5px] font-semibold ${
                hovered.status === "RUNNING"
                  ? "bg-[var(--color-tint-cool)] text-run"
                  : hovered.status === "FAILED" || hovered.failedJobs > 0
                    ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]"
                    : "bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)]"
              }`}
            >
              {hovered.status}
            </span>
            <span className="num font-medium">{ms(hovered.duration)}</span>
            <span className="text-mist truncate max-w-[420px] code">{hovered.description}</span>
          </div>
        ) : (
          <span className="font-medium text-ink">
            Engine Query Activity ({count(rows.length)} in slot · click any bar to inspect DAG)
          </span>
        )}
        <span className="flex items-center gap-3 shrink-0">
          <span className="inline-flex items-center gap-1"><span className="w-2 h-2 rounded-full bg-run" /> Running</span>
          <span className="inline-flex items-center gap-1"><span className="w-2 h-2 rounded-full bg-fail" /> Failed</span>
          <span className="inline-flex items-center gap-1"><span className="w-2 h-2 rounded-full bg-[var(--color-heat-2)]" /> Completed</span>
        </span>
      </div>
      <svg viewBox={`0 0 ${W} ${H + 16}`} className="w-full h-[80px] select-none" role="img" aria-label="Query activity over selected 24h-capped time slot">
        <line x1={0} x2={W} y1={H} y2={H} stroke="var(--color-steel-2)" />
        {rows.map((r) => {
          const clampedTs = Math.min(to, Math.max(from, r.submissionTime || to));
          const x = 8 + ((clampedTs - from) / span) * (W - 16);
          const norm = Math.log10(1 + Math.max(0, r.duration)) / logMax;
          const barH = Math.max(6, norm * (H - 10));
          const isRun = r.status === "RUNNING";
          const isFail = r.status === "FAILED" || r.failedJobs > 0;
          const isSel = r.id === selectedId;
          const fill = isRun ? "var(--color-run)" : isFail ? "var(--color-fail)" : heat(0.25 + 0.75 * norm);
          return (
            <g
              key={r.id}
              className="cursor-pointer"
              onClick={() => onSelect(r.id)}
              onMouseEnter={() => setHovered(r)}
              onMouseLeave={() => setHovered((cur) => (cur?.id === r.id ? null : cur))}
            >
              <line
                x1={x}
                x2={x}
                y1={H}
                y2={H - barH}
                stroke={fill}
                strokeWidth={isSel ? 4.5 : hovered?.id === r.id ? 4 : rows.length > 200 ? 1.8 : 2.8}
                strokeLinecap="round"
                opacity={isSel || hovered?.id === r.id ? 1 : 0.78}
              />
              {isSel && (
                <circle cx={x} cy={H - barH} r={4.5} fill={fill} stroke="var(--color-steel-0)" strokeWidth={1.5} />
              )}
            </g>
          );
        })}
        {[0, 0.25, 0.5, 0.75, 1].map((f) => (
          <text
            key={f}
            x={f === 0 ? 8 : f === 1 ? W - 8 : f * W}
            y={H + 12}
            fontSize={10}
            fill="var(--color-mist)"
            textAnchor={f === 0 ? "start" : f === 1 ? "end" : "middle"}
            className="num"
          >
            {fmtClock(from + f * span)}
          </text>
        ))}
      </svg>
    </div>
  );
}

function QueriesTab({
  id,
  attempt,
  focus,
  running,
  pollMs,
  onStage,
}: {
  id: string;
  attempt: string | null;
  focus: number | null;
  running: boolean;
  pollMs?: number;
  onStage: (s: string) => void;
}) {
  const [sel, setSel] = useState<number | null>(focus);
  const [typed, setTyped] = useState("");
  const [qFilter, setQFilter] = useState("");
  const [statusFilter, setStatusFilter] = useState<QueryStatusFilter>("all");
  const [qSort, setQSort] = useState<QuerySortMode>("live");
  const [listOpen, setListOpen] = useState(true);
  const [visibleLimit, setVisibleLimit] = useState(150);

  // Strict <= 24h time window (server-side filtered via /v2/apps/{id}/sql)
  const [windowState, setWindowState] = useState<TimeWindow>(() => makePresetWindow(6 * 60 * 60_000));
  const [anchorMs, setAnchorMs] = useState<number>(() => Date.now());

  useEffect(() => {
    const t = setTimeout(() => setQFilter(typed), 200);
    return () => clearTimeout(t);
  }, [typed]);

  useEffect(() => {
    setVisibleLimit(150);
  }, [windowState, statusFilter, qFilter, qSort]);

  const effectiveRange = useMemo(() => {
    if (windowState.presetMs != null) {
      const end = running ? Date.now() : anchorMs;
      return { from: end - windowState.presetMs, to: end };
    }
    const c = clampWindow(windowState.from, windowState.to);
    return { from: c.from, to: c.to };
  }, [windowState, running, anchorMs]);

  const slot = useLoad(
    () =>
      api.appSqlSlot(id, attempt, {
        from: windowState.presetMs != null && !running ? undefined : effectiveRange.from,
        to: windowState.presetMs != null && !running ? undefined : effectiveRange.to,
        status: statusFilter,
        q: qFilter,
        sort: qSort,
        limit: 500,
      }),
    [id, attempt, effectiveRange.from, effectiveRange.to, statusFilter, qFilter, qSort, windowState.presetMs, running],
    pollMs,
  );

  // Sync anchor to engine's latest activity timestamp on initial load for completed engines
  useEffect(() => {
    if (slot.data && !running && slot.data.anchorMs > 0 && Math.abs(slot.data.anchorMs - anchorMs) > 60_000) {
      setAnchorMs(slot.data.anchorMs);
    }
  }, [slot.data, running, anchorMs]);

  useEffect(() => {
    if (focus != null) setSel(focus);
  }, [focus]);

  const rows = slot.data?.rows ?? [];

  useEffect(() => {
    if (sel == null && rows.length > 0) {
      setSel(rows[0].id);
    }
  }, [rows, sel]);

  const selectedRow = useMemo(() => rows.find((r) => r.id === sel) ?? null, [rows, sel]);
  const graph = useLoad<PlanGraph | null>(
    () => (sel == null ? Promise.resolve(null) : api.plan(id, attempt, sel)),
    [id, attempt, sel],
    selectedRow?.status === "RUNNING" ? pollMs : undefined,
  );

  const planStages = useMemo(() => {
    if (!graph.data) return [];
    const set = new Set<string>();
    for (const n of graph.data.nodes) {
      for (const s of n.stages) set.add(s);
    }
    return [...set].sort((a, b) => Number(a.split(".")[0]) - Number(b.split(".")[0]));
  }, [graph.data]);

  if (slot.error) return <ErrorNote error={slot.error} />;
  if (!slot.data) return <Loading what="queries" />;
  if (slot.data.totalExecutions === 0) return <Empty title="No SQL queries yet">This engine has not executed any SQL queries yet.</Empty>;

  const d = slot.data;
  const maxDur = Math.max(1, ...rows.map((q) => q.duration));
  const shownRows = rows.slice(0, visibleLimit);

  return (
    <div>
      {/* Strict <=24h Time Window & Status Filter Bar */}
      <div className="flex flex-wrap items-center justify-between gap-2.5 mb-3 text-[12px]">
        <TimeWindowPicker
          value={{ from: d.from, to: d.to, presetMs: windowState.presetMs }}
          onChange={setWindowState}
          anchorNow={running ? Date.now() : d.anchorMs}
        />

        <div className="flex flex-wrap items-center gap-2">
          {d.p50Ms != null && (
            <span className="hidden xl:inline text-mist num mr-1">
              Slot p50 <strong className="text-ink font-medium">{ms(d.p50Ms)}</strong> · p95{" "}
              <strong className="text-ink font-medium">{ms(d.p95Ms!)}</strong>
            </span>
          )}
          <select
            aria-label="Sort queries"
            value={qSort}
            onChange={(e) => setQSort(e.target.value as QuerySortMode)}
            className="px-2.5 py-1 rounded-lg border border-steel-2 bg-steel-0 text-ink text-[12px]"
          >
            <option value="live">Running + Newest</option>
            <option value="duration">Slowest first</option>
            <option value="oldest">Oldest first</option>
          </select>
        </div>
      </div>

      {/* Status Pills */}
      <div className="flex flex-wrap items-center gap-1.5 mb-3 text-[12px]">
        {(
          [
            ["all", `In slot (${count(d.inSlot)} of ${count(d.totalExecutions)})`],
            ["running", `Running (${count(d.counts.running)})`],
            ["failed", `Failed (${count(d.counts.failed)})`],
            ["slow", `Slow >10s (${count(d.counts.slow)})`],
          ] as [QueryStatusFilter, string][]
        ).map(([k, label]) => (
          <button
            key={k}
            type="button"
            onClick={() => setStatusFilter(k)}
            className={`inline-flex items-center gap-1.5 px-2.5 py-1 rounded-full border transition-colors ${
              statusFilter === k
                ? k === "running"
                  ? "border-run bg-[var(--color-tint-cool)] text-run font-medium"
                  : k === "failed"
                    ? "border-fail bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] font-medium"
                    : "border-ink bg-steel-2 text-ink font-medium"
                : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
            }`}
          >
            {k === "running" && <span className={`w-1.5 h-1.5 rounded-full bg-run ${d.counts.running > 0 ? "animate-pulse" : ""}`} />}
            {label}
          </button>
        ))}
        {d.truncated && (
          <span className="text-[11.5px] text-mist ml-auto">
            Showing top {rows.length} of {count(d.matched)} matches — narrow the slot or filter
          </span>
        )}
      </div>

      {/* Interactive Query Activity Timeline */}
      <QueryActivityStrip rows={rows} from={d.from} to={d.to} selectedId={sel} onSelect={(qid) => setSel(qid)} />

      {/* Master-Detail Query Workbench */}
      <div className={listOpen ? "grid lg:grid-cols-[320px_minmax(0,1fr)] gap-5 items-start" : ""}>
        {listOpen && (
          <div className="card p-2.5 flex flex-col max-h-[82vh]">
            <div className="mb-2">
              <input
                type="text"
                value={typed}
                onChange={(e) => setTyped(e.target.value)}
                placeholder={`Filter ${count(d.inSlot)} queries in slot…`}
                className="w-full px-2.5 py-1.5 text-[12px] rounded-lg border border-steel-2 bg-steel-1 text-ink placeholder:text-faint"
              />
            </div>
            {rows.length === 0 ? (
              <p className="text-[12.5px] text-mist text-center py-8 px-3">
                No queries in this time slot. Use ‹ / › above to step across 24h slots.
              </p>
            ) : (
              <ul className="overflow-y-auto space-y-1 pr-0.5" aria-label="Queries">
                {shownRows.map((q) => {
                  const isRun = q.status === "RUNNING";
                  const isFail = q.status === "FAILED" || q.failedJobs > 0;
                  return (
                    <li key={q.id}>
                      <button
                        onClick={() => setSel(q.id)}
                        aria-current={sel === q.id}
                        className={`w-full text-left px-2.5 py-2 rounded-lg border transition-colors ${
                          sel === q.id
                            ? "bg-[var(--color-tint-cool)]/65 border-cool/45"
                            : "border-transparent hover:bg-steel-1"
                        }`}
                      >
                        <div className="flex items-center justify-between gap-2 num text-[12px]">
                          <span className="flex items-center gap-1.5 font-semibold">
                            {isRun && <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />}
                            {isFail && <span className="w-1.5 h-1.5 rounded-full bg-fail" />}
                            Query #{q.id}
                          </span>
                          <span className={isRun ? "text-run font-semibold" : isFail ? "text-fail font-semibold" : "text-mist"}>
                            {isRun ? `running · ${ms(q.duration)}` : ms(q.duration)}
                          </span>
                        </div>
                        <div className="truncate text-[11.5px] text-mist mt-0.5 code">{q.description || "(no description)"}</div>
                        <div className="flex items-center justify-between gap-2 mt-1.5">
                          <div className="flex-1 h-1 rounded-full bg-steel-2 overflow-hidden">
                            <div
                              className="h-full rounded-full"
                              style={{
                                width: `${Math.max(4, (q.duration / maxDur) * 100)}%`,
                                background: isRun ? "var(--color-run)" : isFail ? "var(--color-fail)" : heat(0.25 + 0.75 * (q.duration / maxDur)),
                              }}
                            />
                          </div>
                          {q.submissionTime > 0 && (
                            <span className="text-[10.5px] text-faint num shrink-0">
                              {new Date(q.submissionTime).toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false })}
                            </span>
                          )}
                        </div>
                      </button>
                    </li>
                  );
                })}
                {rows.length > visibleLimit && (
                  <li className="pt-1 text-center">
                    <button
                      type="button"
                      onClick={() => setVisibleLimit((n) => n + 150)}
                      className="w-full py-1.5 rounded-md border border-steel-2 bg-steel-1 text-[12px] text-cool hover:underline"
                    >
                      Show more ({rows.length - visibleLimit} remaining)
                    </button>
                  </li>
                )}
              </ul>
            )}
          </div>
        )}

        <div className="min-w-0">
          {graph.error && <ErrorNote error={graph.error} />}
          {graph.data ? (
            <>
              <div className="card px-4 py-3 mb-3 space-y-2">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2 min-w-0">
                    <button
                      type="button"
                      onClick={() => setListOpen((v) => !v)}
                      className="px-2 py-0.5 rounded-md border border-steel-2 bg-steel-1 text-[11.5px] text-mist hover:text-ink"
                      title="Toggle query list sidebar"
                    >
                      {listOpen ? "◀ Hide list" : "▶ Show queries"}
                    </button>
                    <h2 className="text-[16px] font-semibold">Query #{graph.data.executionId}</h2>
                    {selectedRow?.status === "RUNNING" ? (
                      <span className="inline-flex items-center gap-1 px-2 py-0.5 rounded-full bg-[var(--color-tint-cool)] text-run text-[11px] font-semibold">
                        <span className="w-1.5 h-1.5 rounded-full bg-run animate-pulse" />
                        RUNNING
                      </span>
                    ) : selectedRow?.status === "FAILED" || (selectedRow?.failedJobs ?? 0) > 0 ? (
                      <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] text-[11px] font-semibold">
                        FAILED
                      </span>
                    ) : (
                      <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)] text-[11px] font-semibold">
                        COMPLETED
                      </span>
                    )}
                    {selectedRow && (
                      <span className="text-[12px] text-mist num">
                        {ms(selectedRow.duration)} · {when(selectedRow.submissionTime)}
                      </span>
                    )}
                  </div>
                  <div className="flex items-center gap-1.5">
                    {graph.data.description && <CopyButton text={graph.data.description} label="Copy SQL" copiedLabel="Copied SQL" />}
                  </div>
                </div>

                {graph.data.description && (
                  <pre className="text-[12px] leading-[1.55] bg-steel-1 border border-steel-2 rounded-lg px-3 py-2 whitespace-pre-wrap break-words max-h-[110px] overflow-auto">
                    <SqlHighlight sql={graph.data.description} maxChars={2000} />
                  </pre>
                )}

                {(planStages.length > 0 || graph.data.joins.length > 0) && (
                  <div className="flex flex-wrap items-center gap-1.5 text-[11.5px]">
                    {planStages.length > 0 && (
                      <>
                        <span className="text-mist">Stages:</span>
                        {planStages.slice(0, 12).map((st) => (
                          <button
                            key={st}
                            type="button"
                            onClick={() => onStage(st.includes(".") ? st : `${st}.0`)}
                            className="px-2 py-0.5 rounded-md bg-steel-1 border border-steel-2 hover:border-cool text-cool code font-medium"
                          >
                            #{st}
                          </button>
                        ))}
                        {planStages.length > 12 && <span className="text-mist">+{planStages.length - 12} more</span>}
                      </>
                    )}
                    {graph.data.joins.length > 0 && (
                      <span className="text-mist ml-auto truncate">Joins: {graph.data.joins.join(", ")}</span>
                    )}
                  </div>
                )}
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

type StageSort = "stageId" | "duration" | "numTasks" | "inputBytes" | "shuffleReadBytes" | "shuffleWriteBytes" | "diskBytesSpilled" | "gcPct";

function StagesTab({ id, attempt, focus, pollMs }: { id: string; attempt: string | null; focus: string | null; pollMs?: number }) {
  const st = useLoad(() => api.v1<StageRow[]>(`applications/${appBase(id, attempt)}/stages`), [id, attempt], pollMs);
  const [open, setOpen] = useState<string | null>(focus);
  const [filter, setFilter] = useState<"all" | "failed" | "spilled">("all");
  const [search, setSearch] = useState("");
  const [sort, setSort] = useState<{ key: StageSort; desc: boolean }>({ key: "stageId", desc: true });
  const [stageLimit, setStageLimit] = useState(100);

  useEffect(() => {
    if (focus) {
      setOpen(focus);
      setTimeout(() => document.getElementById(`stage-${focus}`)?.scrollIntoView({ block: "center" }), 50);
    }
  }, [focus, st.data]);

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

  const failedCount = enriched.filter((s) => s.numFailedTasks > 0 || s.status === "FAILED").length;
  const spilledCount = enriched.filter((s) => s.diskBytesSpilled > 0).length;
  const maxDur = Math.max(1, ...enriched.map((r) => (Number.isFinite(r.duration) ? r.duration : 0)));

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
          <input
            type="text"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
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
            {rows.slice(0, stageLimit).map((s) => {
              const key = `${s.stageId}.${s.attemptId}`;
              const isOpen = open === key;
              return [
                <tr key={key} id={`stage-${key}`} className="cursor-pointer" onClick={() => setOpen(isOpen ? null : key)} aria-expanded={isOpen}>
                  <td className="num whitespace-nowrap font-medium">
                    <span className="text-mist mr-1.5 text-[10px]">{isOpen ? "▼" : "▶"}</span>
                    {s.stageId}
                    {s.attemptId ? <span className="text-mist">.{s.attemptId}</span> : null}
                    {s.status !== "COMPLETE" && (
                      <span className="ml-2 px-1.5 py-0.2 rounded bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] text-[10.5px] font-semibold">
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
                          background: heat(0.25 + 0.75 * (Math.max(0, s.duration) / maxDur)),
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
        {rows.length > stageLimit && (
          <div className="px-4 py-3 border-t border-steel-2 bg-steel-1 flex items-center justify-between text-[12.5px]">
            <span className="text-mist num">Showing {stageLimit} of {count(rows.length)} stages</span>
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
  const tasks = [...d.data.tasks].sort((a, b) => a.durationMs - b.durationMs);
  if (tasks.length === 0) return <p className="text-mist py-3">No successful tasks retained for this stage.</p>;
  const p50 = Math.max(1, tasks[Math.floor(tasks.length * 0.5)].durationMs);
  const p95 = tasks[Math.min(tasks.length - 1, Math.floor(tasks.length * 0.95))].durationMs;
  const p99 = tasks[Math.min(tasks.length - 1, Math.floor(tasks.length * 0.99))].durationMs;
  const max = Math.max(1, tasks[tasks.length - 1].durationMs);
  const skew = max / p50;
  const w = 900;
  const h = 110;
  const bw = w / tasks.length;

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-x-6 gap-y-1.5 text-[12.5px] num">
        <span className="font-semibold">{count(tasks.length)} tasks sorted by duration</span>
        <span className="text-mist">p50 {ms(p50)}</span>
        <span className="text-mist">p95 {ms(p95)}</span>
        <span className="text-mist">p99 {ms(p99)}</span>
        <span className="text-ink font-medium">max {ms(max)}</span>
        <span
          className={`px-2 py-0.5 rounded-full text-[11px] font-semibold ${
            skew >= 3
              ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]"
              : "bg-steel-2 text-mist"
          }`}
        >
          {skew.toFixed(1)}× skew (max/p50)
        </span>
      </div>
      <div className="rounded-md border border-steel-2 bg-steel-0 p-2">
        <svg viewBox={`0 0 ${w} ${h}`} width="100%" height={h} preserveAspectRatio="none" role="img" aria-label="Task durations sorted, slowest on the right">
          {tasks.map((t, i) => {
            const bh = Math.max(2, (t.durationMs / max) * (h - 4));
            const r = t.durationMs / p50;
            return (
              <rect
                key={t.taskId}
                x={i * bw}
                y={h - bh}
                width={Math.max(bw - (bw > 3 ? 1 : 0), 0.6)}
                height={bh}
                fill={heat(Math.min(1, 0.1 + Math.log2(Math.max(r, 1)) / 3.2))}
              >
                <title>{`Task ${t.taskId} (exec ${t.executorId}): ${ms(t.durationMs)}`}</title>
              </rect>
            );
          })}
        </svg>
      </div>
      <div>
        <div className="text-[11.5px] font-semibold uppercase tracking-wide text-mist mb-1.5">Top 5 slowest straggler tasks</div>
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
              {tasks
                .slice(-5)
                .reverse()
                .map((t) => (
                  <tr key={t.taskId}>
                    <td className="num font-medium">{t.taskId}</td>
                    <td className="code text-mist">{t.executorId}</td>
                    <td className="r num font-semibold text-[var(--color-heat-3)]">{ms(t.durationMs)}</td>
                    <td className="r num text-mist">{t.inputBytes ? bytes(t.inputBytes) : "–"}</td>
                    <td className="r num text-mist">{t.shuffleReadBytes ? bytes(t.shuffleReadBytes) : "–"}</td>
                    <td className={`r num ${t.spillBytes ? "text-fail font-medium" : "text-mist"}`}>
                      {t.spillBytes ? bytes(t.spillBytes) : "–"}
                    </td>
                    <td className="r num text-mist">{t.gcMs ? ms(t.gcMs) : "–"}</td>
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

type ExecSort = "id" | "totalCores" | "totalTasks" | "failedTasks" | "totalDuration" | "gcRatio" | "totalInputBytes" | "totalShuffleRead";

function ExecutorsTab({ id, attempt, pollMs }: { id: string; attempt: string | null; pollMs?: number }) {
  const ex = useLoad(() => api.v1<ExecRow[]>(`applications/${appBase(id, attempt)}/allexecutors`), [id, attempt], pollMs);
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
        <input
          type="text"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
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
