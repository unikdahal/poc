import type { PlanGraph, CometReport } from "./api";
import { MAX_WINDOW_MS } from "./components/TimeWindowPicker";
import { withBase } from "./router";

// Statement search: the /v2/queries API.

export interface QueryRow {
  key: string;
  appId: string;
  attemptId: string | null;
  engineName: string;
  statementId: string | null;
  sessionId: string | null;
  user: string | null;
  sparkUser: string;
  state: "RUNNING" | "FINISHED" | "FAILED" | "CANCELED" | "INCOMPLETE";
  submitted: number;
  finished: number | null;
  durationMs: number | null;
  error: string | null;
  executionIds: number[];
  jobCount: number;
  tasks: number;
  failedTasks: number;
  cpuTimeMs: number;
  runTimeMs: number;
  inputBytes: number;
  inputRecords: number;
  outputBytes: number;
  shuffleReadBytes: number;
  shuffleWriteBytes: number;
  spillBytes: number;
  tablesRead: string[];
  tablesWritten: string[];
  joins: string[];
  fingerprint: string;
  source: string;
  sqlLen: number;
  sqlHead: string;
  /** compute used: task time at the engine's price per allocated core */
  costUsd: number;
  /** text searches: the passage around the first match */
  snippet?: { before: string; match: string; after: string } | null;
}

export type NativeProfile = Pick<CometReport, "detected" | "explainFallbackEnabled" | "summary" | "jvmOperators" | "reasons"> & { executionId: number };

export interface QueryDetail extends QueryRow {
  comet?: NativeProfile;
  sql: string;
  /** the plan of the statement's longest SQL execution, when the engine's log is still there */
  plan: PlanGraph | null;
  planIds?: number[];
  planNote: string | null;
  /** set by the development sample only */
  sample?: boolean;
}

export interface QuerySearch {
  from: number;
  to: number;
  hits: QueryRow[];
  matched: number;
  inRange: number;
  parts: number;
  blocksScanned: number;
  blocksSkipped: number;
  bytesScanned: number;
  elapsedMs: number;
  facets: { users: [string, number][]; states: [string, number][]; engines: [string, number][] };
  /** matching statements per bucket of binMs from `from`, split ok / failed */
  histogram: { binMs: number; ok: number[]; failed: number[] };
  /** set by the development sample only */
  sample?: boolean;
}

export interface FailureGroup {
  count: number;
  durationMs: number;
  timed: number;
  bins: number[];
  first: number;
  latest: Pick<QueryRow, "key" | "appId" | "attemptId" | "submitted" | "finished" | "failedTasks" | "jobCount" | "executionIds" | "sqlHead" | "error" | "fingerprint"> & { user: string };
}

export interface FailureSearch extends QuerySearch {
  failures: { groups: Record<string, FailureGroup>; users: number; engines: number; partial: boolean };
}

export interface QueryParams {
  reason?: string;
  error?: string;
  from: number;
  to: number;
  q: string;
  user: string;
  state: string;
  /** filter to a single long-running engine (appId) */
  app?: string;
  minDurationMs: number;
  sort: string;
  /** only runs of one query */
  fp?: string;
  limit?: number;
}

// ------------------------------------------------------------- client

/** Statement search is not offered here (older server, indexing off, server down). */
export class SearchUnavailable extends Error {}

export async function call<T>(url: string, signal?: AbortSignal): Promise<T> {
  let r: Response;
  try {
    r = await fetch(withBase(url), { signal });
  } catch (error) {
    if (signal?.aborted) throw error;
    throw new SearchUnavailable("Ember is not reachable.");
  }
  if (r.ok) return (await r.json()) as T;
  const body = await r.json().catch(() => null);
  const msg: string = body?.error ?? `Request failed (${r.status})`;
  // an older Ember without statement search answers "no such resource";
  // 503: indexing is off; 502/504: the dev proxy has no server behind it
  const missingRoute = r.status === 404 && msg.startsWith("no such resource");
  if (missingRoute || [502, 503, 504].includes(r.status)) throw new SearchUnavailable(msg);
  throw new Error(msg);
}

/** In development, fall back to a generated sample day when no server answers. */
async function devSample<T>(e: unknown, use: (s: typeof import("./sample")) => T): Promise<T> {
  if (import.meta.env.DEV && e instanceof SearchUnavailable) return use(await import("./sample"));
  throw e;
}

function queryString(p: QueryParams) {
  const qs = new URLSearchParams({ from: String(p.from), to: String(p.to) });
  qs.set("binMs", String(Math.ceil((p.to - p.from) / 96)));
  if (p.q.trim()) qs.set("q", p.q);
  if (p.reason) qs.set("reason", p.reason);
  if (p.error?.trim()) qs.set("error", p.error);
  if (p.user) qs.set("user", p.user);
  if (p.state) qs.set("state", p.state);
  if (p.app) qs.set("app", p.app);
  if (p.minDurationMs) qs.set("minDurationMs", String(p.minDurationMs));
  if (p.fp) qs.set("fp", p.fp);
  if (p.sort && p.sort !== "start") qs.set("sort", p.sort);
  if (p.limit != null) qs.set("limit", String(p.limit));
  return qs;
}

export async function searchFailures(p: QueryParams, signal: AbortSignal): Promise<FailureSearch> {
  const qs = queryString(p);
  qs.set("failures", "1");
  qs.set("limit", "0");
  qs.set("binMs", String(Math.max(60_000, Math.ceil((p.to - p.from) / 48))));
  const data = await call<FailureSearch>(`/v2/queries?${qs}`, signal);
  if (!data.failures) throw new SearchUnavailable("This server does not support failure grouping.");
  return data;
}

export async function searchQueries(p: QueryParams, signal?: AbortSignal): Promise<QuerySearch> {
  const qs = queryString(p);
  try {
    return await call<QuerySearch>(`/v2/queries?${qs}`, signal);
  } catch (e) {
    if (p.reason || p.error) throw e;
    return devSample(e, (s) => s.searchSample(p));
  }
}

const enc = encodeURIComponent;

export function statementPath(r: Pick<QueryRow, "appId" | "attemptId" | "key">) {
  return `${enc(r.appId)}/${enc(r.attemptId ?? "_")}/${enc(r.key)}`;
}

/** One statement with its full SQL; `plan` also loads the plan (slower the first time). */
export async function getStatement(r: Pick<QueryRow, "appId" | "attemptId" | "key">, plan: boolean | "summary", signal?: AbortSignal, execution?: number): Promise<QueryDetail> {
  try {
    const params = new URLSearchParams();
    if (plan !== true) params.set("plan", String(plan));
    if (execution != null) params.set("execution", String(execution));
    return await call<QueryDetail>(`/v2/queries/${statementPath(r)}${params.size ? "?" + params : ""}`, signal);
  } catch (e) {
    const d = await devSample(e, (s) => s.sampleStatement(r.key, r.appId));
    if (!d) throw new Error("No such statement in the sample data.");
    return d;
  }
}

/** Runs of the same query nearest in time to `around`, oldest first. */
export async function getRuns(fp: string, around: number, limit = 60, signal?: AbortSignal): Promise<QueryRow[]> {
  try {
    return (await call<{ runs: QueryRow[] }>(`/v2/query-runs/${enc(fp)}?around=${around}&limit=${limit}`, signal)).runs;
  } catch (e) {
    return devSample(e, (s) => s.sampleRuns(fp, around, limit));
  }
}

export interface RecoverySearch extends QuerySearch {
  recovered: { engines: number; users: number; failedTasks: number; partial: boolean };
}

export async function searchRecovered(p: QueryParams, signal: AbortSignal) {
  const qs = queryString(p);
  qs.set("recovered", "1");
  const data = await call<RecoverySearch>(`/v2/queries?${qs}`, signal);
  if (!data.recovered) throw new SearchUnavailable("This server does not support recovery search.");
  return data;
}

export function engineEvents(id: string, attempt: string | null, end: number) {
  const to = Math.max(end + 1, 60_000);
  const p = new URLSearchParams({ app: id, from: String(Math.max(0, to - MAX_WINDOW_MS)), to: String(to) });
  if (attempt) p.set("attempt", attempt);
  return `/failures/events?${p}`;
}

export function eventPath(row: Pick<QueryRow, "appId" | "attemptId" | "submitted" | "finished" | "executionIds" | "key">) {
  const to = Math.max(row.submitted + 60_000, (row.finished ?? Date.now()) + 1);
  const p = new URLSearchParams({
    app: row.appId, statement: row.key, from: String(Math.max(row.submitted, to - MAX_WINDOW_MS)), to: String(to),
  });
  if (row.attemptId) p.set("attempt", row.attemptId);
  if (row.executionIds.length) p.set("executions", row.executionIds.slice(0, 32).join(","));
  return `/failures/events?${p}`;
}
