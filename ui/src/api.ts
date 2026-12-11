// Typed access to Ember's /v2 API and Spark's /api/v1.
import { withBase } from "./router";

export type Severity = "CRITICAL" | "WARN" | "INFO" | "NONE";

export interface RunRow {
  id: string;
  attemptId: string | null;
  name: string;
  user: string;
  startTime: number;
  endTime: number;
  lastUpdated: number;
  duration: number;
  completed: boolean;
  /** the log is final but has no end event (the driver was killed) */
  incomplete?: boolean;
  sparkVersion: string;
  indexed: boolean;
  status: string;
  costUsd: number | null;
  coreHours: number | null;
  idleFraction: number | null;
  severity: Severity | null;
  findings: number | null;
  tasks: number | null;
  failedTasks: number | null;
  inputBytes: number | null;
  shuffleBytes: number | null;
  spillBytes: number | null;
  fingerprint: string | null;
  tags: Record<string, string> | null;
}

export interface Finding {
  id: string;
  category: "SKEW" | "SPILL" | "GC" | "OOM" | "SMALL_FILES" | "IDLE" | "BROADCAST" | "STREAMING";
  severity: Severity;
  stage_id: number | null;
  stage_attempt_id: number | null;
  sql_execution_id: number | null;
  title: string;
  evidence: Record<string, unknown>;
  recommendation: string;
  estimated_savings_pct: number | null;
}

export interface CostEstimate {
  profile: { name: string; vcpu_hour_usd: number; memory_gb_hour_usd: number; spot_discount: number };
  total_usd: number;
  core_hours: number;
  memory_gb_hours: number;
  executors: { executor_id: string; cores: number; memory_gb: number; hours: number; usd: number }[];
  assumptions: string[];
}

export interface Utilization {
  app_start_ms: number;
  app_end_ms: number;
  allocated_core_ms: number;
  busy_core_ms: number;
  idle_fraction: number;
  driver_gaps: [number, number][];
}

export interface Diagnostics {
  appId: string;
  attemptId: string | null;
  findings: Finding[];
  cost: CostEstimate;
  utilization: Utilization;
  totals: Record<string, number>;
  tables: { executionId: number; read: string[]; written: string[] }[];
  previousRun: null | {
    appId: string;
    attemptId: string;
    configChanges: { key: string; base: string | null; target: string | null }[];
    metricDeltas: MetricDelta[];
  };
  notes: string[];
}

export interface MetricDelta {
  metric: string;
  base: number;
  target: number;
  delta: number;
  delta_pct: number | null;
}

export interface Summary {
  id: string;
  name: string;
  attempt: {
    attempt_id: string | null;
    start_time: number;
    end_time: number;
    last_updated: number;
    duration: number;
    spark_user: string;
    completed: boolean;
    app_spark_version: string;
  };
  incomplete?: boolean;
  source: "replay" | "snapshot" | "tail";
  loadMillis: number;
  window: { start: number; end: number };
  counts: { jobs: number; stages: number; tasksRetained: number; executors: number; sqlExecutions: number; streamingQueries?: number };
}

export interface StreamingProgress {
  batchId: number;
  timestampMs: number;
  batchDurationMs: number;
  numInputRows: number;
  inputRowsPerSecond: number | null;
  processedRowsPerSecond: number | null;
  durationsMs: [string, number][];
  watermark: string | null;
  stateRowsTotal: number;
  stateRowsUpdated: number;
  stateMemoryBytes: number;
  sources: { description: string; numInputRows: number; inputRowsPerSecond: number | null; processedRowsPerSecond: number | null; maxOffsetsBehindLatest: number | null }[];
  sink: string | null;
}

export interface StreamingQuery {
  id: string;
  runId: string;
  name: string | null;
  startMs: number;
  endMs: number | null;
  exception: string | null;
  active: boolean;
  batchesSeen: number;
  progress: StreamingProgress[];
}

export interface UtilSeries {
  bucketMs: number;
  summary: Utilization;
  series: { t: number; allocated_cores: number; busy_cores: number }[];
}

export interface PlanNode {
  id: number;
  name: string;
  desc: string;
  cluster: number | null;
  isCluster: boolean;
  metrics: { name: string; type: string; value: string | null; total: number | null }[];
  heat: { timeMs: number; spillBytes: number; shuffleBytes: number; rows: number };
  stages: string[];
  table: string | null;
}

export interface PlanGraph {
  executionId: number;
  description: string | null;
  submissionTime: number;
  completionTime: number | null;
  jobs: number[];
  nodes: PlanNode[];
  edges: { from: number; to: number }[];
  tablesRead: string[];
  tablesWritten: string[];
  joins: string[];
}

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

async function get<T>(url: string): Promise<T> {
  const r = await fetch(withBase(url));
  if (!r.ok) {
    let msg = await r.text();
    try {
      msg = JSON.parse(msg).error ?? msg;
    } catch {
      /* plain text */
    }
    throw new ApiError(r.status, msg);
  }
  return r.json() as Promise<T>;
}

export function appBase(id: string, attempt?: string | null) {
  return attempt ? `${encodeURIComponent(id)}/${encodeURIComponent(attempt)}` : encodeURIComponent(id);
}

export const api = {
  status: () => get<Record<string, unknown>>("/v2/status"),
  runs: (q = "", severity = "", from: number | null = null, to: number | null = null) =>
    get<RunRow[]>(
      `/v2/apps?q=${encodeURIComponent(q)}&severity=${encodeURIComponent(severity)}${from != null ? `&from=${from}` : ""}${to != null ? `&to=${to}` : ""}`,
    ),
  /** Local days (midnight, epoch ms) on which applications started, with counts. */
  runDays: () => get<{ day: number; runs: number }[]>(`/v2/app-days?tzOffsetMin=${new Date().getTimezoneOffset()}`),
  summary: (id: string, a?: string | null) => get<Summary>(`/v2/apps/${appBase(id, a)}/summary`),
  diagnostics: (id: string, a?: string | null) => get<Diagnostics>(`/v2/apps/${appBase(id, a)}/diagnostics`),
  utilization: (id: string, a?: string | null) => get<UtilSeries>(`/v2/apps/${appBase(id, a)}/utilization`),
  streaming: (id: string, a?: string | null) => get<{ queries: StreamingQuery[] }>(`/v2/apps/${appBase(id, a)}/streaming`),
  plan: (id: string, a: string | null | undefined, exec: number) =>
    get<PlanGraph>(`/v2/apps/${appBase(id, a)}/sql/${exec}/graph`),
  stageTasks: (id: string, a: string | null | undefined, s: number, sa: number) =>
    get<{ tasks: { taskId: number; index: number; executorId: string; durationMs: number; shuffleReadBytes: number | null; inputBytes: number | null; spillBytes: number | null; gcMs: number | null }[] }>(
      `/v2/apps/${appBase(id, a)}/stages/${s}/${sa}/skew`,
    ),
  timeline: async (id: string, a?: string | null) => {
    const r = await fetch(withBase(`/v2/apps/${appBase(id, a)}/timeline/tasks`));
    if (!r.ok) throw new ApiError(r.status, await r.text());
    return decodeTimeline(await r.arrayBuffer());
  },
  tables: () => get<{ table: string; readRuns: number; writeRuns: number }[]>("/v2/tables"),
  tableRuns: (t: string) =>
    get<{ table: string; runs: { appId: string; attemptId: string; name: string; startTime: number; durationMs: number | null; status: string; costUsd: number; severity: Severity; uses: { mode: string; executionId: number }[] }[] }>(
      `/v2/tables/${encodeURIComponent(t)}/runs`,
    ),
  pipelines: () => get<{ fingerprint: string; runs: number; totalCostUsd: number; lastRun: number }[]>("/v2/pipelines"),
  trends: (fp: string, days: number) =>
    get<{ runs: { appId: string; attemptId: string; name: string; startTime: number; durationMs: number | null; costUsd: number; inputBytes: number; shuffleBytes: number; spillBytes: number; failedTasks: number; severity: Severity; status: string }[] }>(
      `/v2/pipelines/${encodeURIComponent(fp)}/trends?days=${days}`,
    ),
  diff: (base: string, target: string) =>
    get<{
      base: { appId: string; name: string; startTime: number };
      target: { appId: string; name: string; startTime: number };
      diff: {
        config_diff: { key: string; base: string | null; target: string | null }[];
        metric_deltas: MetricDelta[];
        plan_diff: { base_execution_id: number; target_execution_id: number; description: string; base_joins: string[]; target_joins: string[]; join_strategy_changes: string[]; operators_added: string[]; operators_removed: string[] }[];
        stage_regressions: { key: string; base_stage_id: number; target_stage_id: number; base_duration_ms: number; target_duration_ms: number; duration_delta_ms: number }[];
        notes: string[];
      };
    }>(`/v2/diff?base=${encodeURIComponent(base)}&target=${encodeURIComponent(target)}`),
  sqlSchema: () => get<{ table: string; columns: { name: string; type: string }[] }[]>("/v2/sql/schema"),
  sql: async (sql: string, limit = 1000) => {
    const r = await fetch(withBase("/v2/sql"), { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ sql, limit }) });
    const j = await r.json();
    if (!r.ok) throw new ApiError(r.status, j.error ?? "query failed");
    return j as { columns: { name: string; type: string }[]; rows: Record<string, unknown>[]; rowCount: number; truncated: boolean; elapsedMs: number };
  },
  // Spark's own API for the tabs that mirror the classic UI
  v1: <T,>(path: string) => get<T>(`/api/v1/${path}`),
};

export interface TimelineData {
  n: number;
  t0: number;
  appStart: number;
  appEnd: number;
  executors: { id: string; cores: number | null; host: string | null }[];
  stages: { stageId: number; attemptId: number; name: string | null }[];
  statuses: string[];
  taskId: Float64Array;
  /** ms after t0; f64 so a days-long engine keeps millisecond precision */
  start: Float64Array;
  duration: Float32Array;
  lane: Int32Array;
  stage: Int32Array;
  status: Int32Array;
}

/** Decodes `/v2/apps/{id}/timeline/tasks` (see the server for the layout). */
export function decodeTimeline(buf: ArrayBuffer): TimelineData {
  const dv = new DataView(buf);
  const magic = String.fromCharCode(dv.getUint8(0), dv.getUint8(1), dv.getUint8(2), dv.getUint8(3));
  if (magic !== "EMB2") throw new Error("not an Ember timeline (reload the page after an upgrade)");
  const hl = dv.getUint32(4, true);
  const header = JSON.parse(new TextDecoder().decode(new Uint8Array(buf, 8, hl)));
  const n: number = header.n;
  let off = 8 + hl;
  const taskId = new Float64Array(buf, off, n);
  off += n * 8;
  const start = new Float64Array(buf, off, n);
  off += n * 8;
  const duration = new Float32Array(buf, off, n);
  off += n * 4;
  const lane = new Int32Array(buf, off, n);
  off += n * 4;
  const stage = new Int32Array(buf, off, n);
  off += n * 4;
  const status = new Int32Array(buf, off, n);
  return { ...header, taskId, start, duration, lane, stage, status };
}
