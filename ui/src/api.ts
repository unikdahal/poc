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
  comet?: boolean;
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
  metrics: { id?: number; name: string; type: string; value: string | null; total: number | null }[];
  measured?: Record<"timeMs" | "rows" | "shuffleBytes" | "spillBytes", boolean>;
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

export interface CometReport {
  detected: boolean;
  pluginEnabled: boolean;
  explainFallbackEnabled: boolean;
  configs: { key: string; value: string }[];
  summary: {
    totalExecutions: number;
    executionsWithComet: number;
    executionsWithFallbacks: number;
    nativeOps: number;
    jvmOps: number;
    transitionOps: number;
    totalOps: number;
    nativeOpPct: number;
    nativeTimeMs: number;
    jvmTimeMs: number;
    transitionTimeMs: number;
    nativeTimePct: number | null;
    totalFallbackReasons: number;
  };
  reasons: {
    reason: string;
    category: string;
    occurrences: number;
    executions: number[];
    operators: string[];
    hint: string | null;
  }[];
  jvmOperators: {
    operator: string;
    count: number;
    timeMs: number;
    executions: number[];
    topReasons: string[];
  }[];
  executions: {
    executionId: number;
    description: string;
    durationMs: number | null;
    nativeOps: number;
    jvmOps: number;
    transitionOps: number;
    nativePct: number;
    nativeTimeMs: number;
    jvmTimeMs: number;
    transitionTimeMs: number;
    fallbacks: { operator: string; reason: string; category: string }[];
  }[];
}

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
  }
}

const CACHE_TTL_MS = 4_000;
const CACHE_MAX = 32;
const respCache = new Map<string, { ts: number; data: unknown }>();
const inflight = new Map<string, Promise<unknown>>();

const TIMELINE_CACHE_MAX = 2;
const TIMELINE_BUDGET = 32 * 1024 * 1024;
const timelineCache = new Map<string, { ts: number; data: TimelineData }>();
const timelineInflight = new Map<string, Promise<TimelineData>>();

export function clearApiCache(): void {
  respCache.clear();
  timelineCache.clear();
}

async function get<T>(url: string): Promise<T> {
  const key = withBase(url);
  const now = Date.now();
  const cached = respCache.get(key);
  if (cached && now - cached.ts < CACHE_TTL_MS) {
    // Refresh LRU position on hit.
    respCache.delete(key);
    respCache.set(key, cached);
    return cached.data as T;
  }
  const existing = inflight.get(key);
  if (existing) return existing as Promise<T>;

  const req = (async () => {
    const r = await fetch(key);
    if (!r.ok) {
      let msg = await r.text();
      try {
        msg = JSON.parse(msg).error ?? msg;
      } catch {
        /* plain text */
      }
      throw new ApiError(r.status, msg);
    }
    const data = (await r.json()) as T;
    // Keep large result sets in the active view only.
    if (Number(r.headers.get("content-length")) > 1024 * 1024 || (Array.isArray(data) && data.length > 1000)) return data;
    for (const [url, entry] of respCache) {
      if (Date.now() - entry.ts >= CACHE_TTL_MS) respCache.delete(url);
    }
    if (respCache.size >= CACHE_MAX) {
      const oldest = respCache.keys().next().value;
      if (oldest != null) respCache.delete(oldest);
    }
    respCache.set(key, { ts: Date.now(), data });
    return data;
  })().finally(() => {
    inflight.delete(key);
  });

  inflight.set(key, req);
  return req;
}

export function appBase(id: string, attempt?: string | null) {
  return attempt ? `${encodeURIComponent(id)}/${encodeURIComponent(attempt)}` : encodeURIComponent(id);
}

export const api = {
  status: () => get<Record<string, unknown>>("/v2/status"),
  runs: (q = "", severity = "", from: number | null = null, to: number | null = null, limit = 500) =>
    get<RunRow[]>(
      `/v2/apps?limit=${limit}&q=${encodeURIComponent(q)}&severity=${encodeURIComponent(severity)}${from != null ? `&from=${from}` : ""}${to != null ? `&to=${to}` : ""}`,
    ),
  /** Local days (midnight, epoch ms) on which applications started, with counts. */
  runDays: () => get<{ day: number; runs: number }[]>(`/v2/app-days?tzOffsetMin=${new Date().getTimezoneOffset()}`),
  summary: (id: string, a?: string | null) => get<Summary>(`/v2/apps/${appBase(id, a)}/summary`),
  diagnostics: (id: string, a?: string | null) => get<Diagnostics>(`/v2/apps/${appBase(id, a)}/diagnostics?previous=false`),
  utilization: (id: string, a?: string | null) => get<UtilSeries>(`/v2/apps/${appBase(id, a)}/utilization`),
  streaming: (id: string, a?: string | null) => get<{ queries: StreamingQuery[] }>(`/v2/apps/${appBase(id, a)}/streaming`),
  comet: (id: string, a?: string | null) => get<CometReport>(`/v2/apps/${appBase(id, a)}/comet`),
  stageTasks: (id: string, a: string | null | undefined, s: number, sa: number) =>
    get<{
      retained: number; sample: number; durations: number[];
      p50: number | null; p95: number | null; p99: number | null;
      slowest: { taskId: number; index: number; executorId: string; durationMs: number; shuffleReadBytes: number | null; inputBytes: number | null; spillBytes: number | null; gcMs: number | null }[];
    }>(
      `/v2/apps/${appBase(id, a)}/stages/${s}/${sa}/skew?compact=1`,
    ),
  timeline: async (id: string, a?: string | null) => {
    const key = withBase(`/v2/apps/${appBase(id, a)}/timeline/tasks`);
    const cached = timelineCache.get(key);
    if (cached && Date.now() - cached.ts < CACHE_TTL_MS * 3) {
      timelineCache.delete(key);
      timelineCache.set(key, cached);
      return cached.data;
    }
    const existing = timelineInflight.get(key);
    if (existing) return existing;
    const req = (async () => {
      const r = await fetch(key);
      if (!r.ok) throw new ApiError(r.status, await r.text());
      const decoded = decodeTimeline(await r.arrayBuffer());
      // All six typed arrays share one ArrayBuffer. Count it exactly once.
      timelineCache.delete(key);
      let size = decoded.taskId.buffer.byteLength;
      if (size > TIMELINE_BUDGET) return decoded;
      for (const entry of timelineCache.values()) size += entry.data.taskId.buffer.byteLength;
      for (const [url, entry] of timelineCache) {
        if (timelineCache.size < TIMELINE_CACHE_MAX && size <= TIMELINE_BUDGET) break;
        size -= entry.data.taskId.buffer.byteLength;
        timelineCache.delete(url);
      }
      timelineCache.set(key, { ts: Date.now(), data: decoded });
      return decoded;
    })().finally(() => {
      timelineInflight.delete(key);
    });
    timelineInflight.set(key, req);
    return req;
  },
  tables: () => get<{ table: string; readRuns: number; writeRuns: number }[]>("/v2/tables"),
  tableRuns: (t: string) =>
    get<{ table: string; runs: { appId: string; attemptId: string; name: string; startTime: number; durationMs: number | null; status: string; costUsd: number; severity: Severity; uses: { mode: string; executionId: number }[] }[] }>(
      `/v2/tables/${encodeURIComponent(t)}/runs`,
    ),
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
