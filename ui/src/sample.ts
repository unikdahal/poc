// Development only: a generated day of Kyuubi-like statements, used by the
// dev server when no Ember answers. Never part of a production build (it is
// imported dynamically behind import.meta.env.DEV).

import type { PlanGraph, PlanNode } from "./api";
import { bytes, count, ms } from "./format";
import type { QueryDetail, QueryParams, QueryRow, QuerySearch } from "./queries";


const TEMPLATES = [
  "SELECT country_name, SUM(amount) AS revenue\nFROM sales.orders o\nJOIN ref.countries c ON o.country_id = c.country_id\nWHERE o.order_date = DATE '2026-12-{d}'\nGROUP BY country_name\nORDER BY revenue DESC",
  "SELECT customer_id, COUNT(*) AS orders, SUM(amount) AS spend\nFROM sales.orders\nWHERE amount > {a} AND order_date >= DATE '2026-12-01'\nGROUP BY customer_id\nORDER BY spend DESC\nLIMIT {l}",
  "INSERT OVERWRITE TABLE mart.daily_revenue PARTITION (dt = '2026-12-{d}')\nSELECT c.region, p.category, SUM(i.quantity * i.unit_price) AS revenue\nFROM sales.order_items i\nJOIN sales.orders o ON i.order_id = o.order_id\nJOIN crm.customers c ON o.customer_id = c.customer_id\nJOIN ref.products p ON i.sku = p.sku\nWHERE o.order_date = DATE '2026-12-{d}'\nGROUP BY c.region, p.category",
  "SELECT * FROM web.sessions WHERE user_id = {k} AND event_ts > TIMESTAMP '2026-12-{d} 00:00:00' ORDER BY event_ts DESC LIMIT 100",
  "SELECT s.carrier, percentile_approx(datediff(s.delivered_at, s.shipped_at), 0.95) AS p95_days\nFROM ops.shipments s\nWHERE s.shipped_at >= DATE '2026-11-01'\nGROUP BY s.carrier",
  "MERGE INTO crm.customers t\nUSING staging.customer_updates s\nON t.customer_id = s.customer_id\nWHEN MATCHED THEN UPDATE SET *\nWHEN NOT MATCHED THEN INSERT *",
  "SELECT l.account_id, SUM(l.debit) - SUM(l.credit) AS balance\nFROM fin.ledger_entries l\nWHERE l.posted_at < DATE '2026-12-{d}'\nGROUP BY l.account_id\nHAVING balance < 0",
  "SELECT o.order_id, o.amount, c.email\nFROM sales.orders o\nJOIN crm.customers c ON o.customer_id = c.customer_id\nWHERE c.tier = 'gold' AND o.amount > {a}",
  "SELECT COUNT(DISTINCT customer_id) FROM sales.orders WHERE country_id IN ({i}, {j})",
  "CREATE TABLE tmp.cohort_{k} AS\nSELECT customer_id, MIN(order_date) AS first_order\nFROM sales.orders\nGROUP BY customer_id",
  "SELECT missing_col FROM sales.orders WHERE order_id = {k}",
];
const USERS = ["asha.k", "vikram.s", "meera.n", "rohan.d", "etl_bot", "dbt_prod", "analyst_7"];
const ERRORS = [
  "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `missing_col` cannot be resolved.",
  "Job aborted due to stage failure: Task 41 in stage 118.0 failed 4 times: ExecutorLostFailure (executor 7 exited caused by one of the running tasks) Reason: Container killed for exceeding memory limits",
  "[TABLE_OR_VIEW_NOT_FOUND] The table or view `staging`.`customer_updates` cannot be found.",
];

function rng(seed: number) {
  let s = seed >>> 0;
  return () => {
    s ^= s << 13;
    s >>>= 0;
    s ^= s >>> 17;
    s ^= s << 5;
    s >>>= 0;
    return s / 4294967296;
  };
}

let sampleCache: { day: number; rows: (QueryRow & { sql: string })[] } | null = null;

export function sampleDay(dayStart: number): (QueryRow & { sql: string })[] {
  if (sampleCache?.day === dayStart) return sampleCache.rows;
  const r = rng(dayStart / 86400000);
  const engines = Array.from({ length: 9 }, () => "spark-" + Array.from({ length: 32 }, () => Math.floor(r() * 16).toString(16)).join(""));
  const rows: (QueryRow & { sql: string })[] = [];
  const n = 1480;
  for (let i = 0; i < n; i++) {
    const ti = Math.floor(r() * TEMPLATES.length);
    const d = String(1 + Math.floor(r() * 9)).padStart(2, "0");
    const sql = TEMPLATES[ti]
      .replaceAll("{d}", d)
      .replaceAll("{a}", String(Math.floor(r() * 900) + 10))
      .replaceAll("{l}", String([10, 50, 100, 500][Math.floor(r() * 4)]))
      .replaceAll("{k}", String(Math.floor(r() * 900000)))
      .replaceAll("{i}", String(Math.floor(r() * 30)))
      .replaceAll("{j}", String(Math.floor(r() * 30)));
    // more statements during working hours
    const hour = Math.min(23.99, Math.max(0, 9.5 + (r() + r() + r() - 1.5) * 5.5 + (r() < 0.15 ? -7 : 0)));
    const submitted = dayStart + Math.floor(hour * 3600000);
    const heavy = ti === 2 || ti === 4 || ti === 6 ? 1 : 0;
    let dur = Math.floor((heavy ? 40000 + r() * 520000 : 300 + r() * 24000) * (r() < 0.04 ? 8 : 1));
    let state: QueryRow["state"] = "FINISHED";
    let error: string | null = null;
    if (ti === 10) {
      state = "FAILED";
      error = ERRORS[0];
      dur = 180 + Math.floor(r() * 300);
    } else if (ti === 5 && r() < 0.5) {
      state = "FAILED";
      error = ERRORS[2];
      dur = 400;
    } else if (heavy && r() < 0.05) {
      state = "FAILED";
      error = ERRORS[1];
    } else if (r() < 0.012) state = "CANCELED";
    const now = Date.now();
    const finished = submitted + dur;
    if (finished > now) state = "RUNNING";
    const input = Math.floor((heavy ? 2e9 + r() * 6e10 : 1e6 + r() * 4e9) * (r() < 0.05 ? 6 : 1));
    const tables = Array.from(sql.matchAll(/\b(?:FROM|JOIN|USING)\s+([a-z_]+\.[a-z_]+)/g)).map((m) => m[1]);
    const written = Array.from(sql.matchAll(/\b(?:TABLE|INTO)\s+([a-z_]+\.[a-z_0-9]+)/g)).map((m) => m[1]);
    const user = USERS[Math.floor(r() * USERS.length)];
    rows.push({
      key: `stmt-${i}`,
      appId: engines[Math.floor(r() * engines.length)],
      attemptId: null,
      engineName: "org.apache.kyuubi.engine.spark.SparkSQLEngine",
      statementId: uuidish(dayStart + i),
      sessionId: null,
      user,
      sparkUser: "livy",
      state,
      submitted,
      finished: state === "RUNNING" ? null : finished,
      durationMs: state === "RUNNING" ? null : dur,
      error,
      executionIds: [i],
      jobCount: 1 + Math.floor(r() * 4),
      tasks: Math.floor(r() * (heavy ? 4000 : 400)) + 1,
      failedTasks: state === "FAILED" ? 4 : 0,
      cpuTimeMs: Math.floor(dur * (2 + r() * 30)),
      runTimeMs: Math.floor(dur * (3 + r() * 40)),
      inputBytes: input,
      inputRecords: Math.floor(input / 120),
      outputBytes: written.length ? Math.floor(input / 9) : 0,
      shuffleReadBytes: Math.floor(input * r() * 0.6),
      shuffleWriteBytes: Math.floor(input * r() * 0.6),
      spillBytes: heavy && r() < 0.3 ? Math.floor(input * r() * 0.3) : 0,
      tablesRead: [...new Set(tables)].filter((t) => !written.includes(t)),
      tablesWritten: [...new Set(written)],
      joins: sql.includes("JOIN") ? (heavy ? ["SortMergeJoin", "BroadcastHashJoin"] : ["BroadcastHashJoin"]) : [],
      fingerprint: `fp${ti}`,
      source: "job-group",
      costUsd: (Math.floor(dur * (3 + r() * 40)) / 3_600_000) * 0.05,
      sqlLen: sql.length,
      sqlHead: sql.slice(0, 400),
      sql,
    });
  }
  sampleCache = { day: dayStart, rows };
  return rows;
}

function fold(s: string) {
  return s.toLowerCase().replace(/\s+/g, " ");
}

/** The same semantics as the server: substring match, case and whitespace insensitive. */
export function searchSample(p: QueryParams): QuerySearch {
  const t0 = performance.now();
  const dayStart = new Date(p.from);
  dayStart.setHours(0, 0, 0, 0);
  const all = [...sampleDay(dayStart.getTime()), ...(new Date(p.to - 1).getDate() !== dayStart.getDate() ? sampleDay(dayStart.getTime() + 86400000) : [])];
  const inRange = all.filter((r) => r.submitted >= p.from && r.submitted < p.to);
  const needle = fold(p.q.trim());
  const users = new Map<string, number>();
  const states = new Map<string, number>();
  const engines = new Map<string, number>();
  const hits: QueryRow[] = [];
  for (const r of inRange) {
    users.set(r.user ?? r.sparkUser, (users.get(r.user ?? r.sparkUser) ?? 0) + 1);
    states.set(r.state, (states.get(r.state) ?? 0) + 1);
    engines.set(r.appId, (engines.get(r.appId) ?? 0) + 1);
    if (p.user && (r.user ?? r.sparkUser) !== p.user) continue;
    if (p.state && r.state !== p.state) continue;
    if (p.minDurationMs && (r.durationMs ?? 0) < p.minDurationMs) continue;
    if (p.fp && r.fingerprint !== p.fp) continue;
    let snippet: QueryRow["snippet"] = null;
    if (needle) {
      const flat = r.sql.replace(/\s+/g, " ");
      const at = fold(flat).indexOf(needle);
      if (at < 0) continue;
      // short statements show whole; otherwise start at a word just before the match
      const a = at < 80 ? 0 : flat.lastIndexOf(" ", at - 24) + 1;
      let b = Math.min(flat.length, at + needle.length + 110);
      if (b < flat.length) b = Math.max(at + needle.length, flat.lastIndexOf(" ", b));
      snippet = {
        before: (a > 0 ? "…" : "") + flat.slice(a, at),
        match: flat.slice(at, at + needle.length),
        after: flat.slice(at + needle.length, b) + (b < flat.length ? "…" : ""),
      };
    }
    hits.push({ ...r, snippet });
  }
  const key = (r: QueryRow) =>
    p.sort === "duration" ? r.durationMs ?? -1 : p.sort === "input" ? r.inputBytes : p.sort === "cpu" ? r.cpuTimeMs : p.sort === "cost" ? r.costUsd : p.sort === "oldest" ? -r.submitted : r.submitted;
  hits.sort((a, b) => key(b) - key(a));
  const top = (m: Map<string, number>) => [...m.entries()].sort((a, b) => b[1] - a[1]);
  const binMs = Math.ceil((p.to - p.from) / 96);
  const nb = Math.ceil((p.to - p.from) / binMs);
  const ok = new Array(nb).fill(0);
  const failed = new Array(nb).fill(0);
  for (const r of hits) {
    const i = Math.floor((r.submitted - p.from) / binMs);
    if (r.state === "FAILED") failed[i]++;
    else ok[i]++;
  }
  return {
    histogram: { binMs, ok, failed },
    from: p.from,
    to: p.to,
    hits: hits.slice(0, p.limit ?? 200),
    matched: hits.length,
    inRange: inRange.length,
    parts: 9,
    blocksScanned: needle ? 9 : 0,
    blocksSkipped: 0,
    bytesScanned: 0,
    elapsedMs: performance.now() - t0,
    facets: { users: top(users), states: top(states), engines: top(engines) },
    sample: true,
  };
}

/** A stable UUID-shaped id, so sample statements look like Kyuubi's. */
function uuidish(seed: number): string {
  let h = (seed ^ 0x9e3779b9) >>> 0;
  let out = "";
  for (let k = 0; k < 32; k++) {
    h = Math.imul(h ^ (h >>> 15), 0x2c1b3c6d) >>> 0;
    h = (h + 0x6d2b79f5) >>> 0;
    out += (h >>> 28).toString(16);
  }
  return `${out.slice(0, 8)}-${out.slice(8, 12)}-4${out.slice(13, 16)}-a${out.slice(17, 20)}-${out.slice(20)}`;
}

function dayOf(t: number) {
  const d = new Date(t);
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}

export function sampleStatement(key: string, appId: string): QueryDetail | null {
  for (let d = 0; d < 7; d++) {
    const hit = sampleDay(dayOf(Date.now()) - d * 86400000).find((r) => r.key === key && r.appId === appId);
    if (hit) return { ...hit, plan: samplePlan(hit), planNote: null, sample: true };
  }
  return null;
}

export function sampleRuns(fp: string, around: number, limit: number): QueryRow[] {
  const rows = sampleDay(dayOf(around)).filter((r) => r.fingerprint === fp && r.durationMs != null);
  rows.sort((a, b) => Math.abs(a.submitted - around) - Math.abs(b.submitted - around));
  return rows.slice(0, limit).sort((a, b) => a.submitted - b.submitted);
}

/** A plausible plan for sample statements (the real one comes from the engine's snapshot). */
function samplePlan(q: QueryRow): PlanGraph {
  const t = Math.max(1, q.durationMs ?? 1000) * 3;
  const mk = (id: number, name: string, desc: string, timeMs: number, shuffle = 0, spill = 0, rows = 0, cluster: number | null = null, table: string | null = null): PlanNode => ({
    id,
    name,
    desc,
    cluster,
    isCluster: false,
    metrics: [
      { name: "duration", type: "timing", value: `total (min, med, max)\n${ms(timeMs)}`, total: timeMs },
      ...(rows ? [{ name: "number of output rows", type: "sum", value: count(rows), total: rows }] : []),
      ...(spill ? [{ name: "spill size", type: "size", value: bytes(spill), total: spill }] : []),
      ...(shuffle ? [{ name: "data size", type: "size", value: bytes(shuffle), total: shuffle }] : []),
    ],
    heat: { timeMs, spillBytes: spill, shuffleBytes: shuffle, rows },
    stages: [`${3 + (id % 4)}.0`],
    table,
  });
  const tr = q.tablesRead.length ? q.tablesRead : ["sales.orders"];
  const nodes: PlanNode[] = [
    mk(0, q.tablesWritten.length ? "Execute InsertIntoHadoopFsRelationCommand" : "CollectLimit", "", t * 0.02, 0, 0, 2400),
    mk(1, "HashAggregate", "HashAggregate(keys=[region, category], functions=[sum(...)])", t * 0.08, 0, 0, 2400),
    mk(2, "Exchange", "Exchange hashpartitioning(region, category, 200)", t * 0.06, q.shuffleWriteBytes * 0.1, 0, 0),
    mk(3, "HashAggregate", "HashAggregate(keys=[region, category], functions=[partial_sum(...)])", t * 0.11, 0, 0, 48000),
    mk(4, "SortMergeJoin", "SortMergeJoin [order_id], [order_id], Inner", t * 0.34, 0, q.spillBytes, 9_800_000),
    mk(5, "Sort", "Sort [order_id ASC NULLS FIRST], false, 0", t * 0.12, 0, q.spillBytes * 0.6, 0),
    mk(6, "Exchange", "Exchange hashpartitioning(order_id, 200)", t * 0.09, q.shuffleWriteBytes * 0.7, 0, 0),
    mk(7, "Scan parquet", `FileScan parquet ${tr[0]}`, t * 0.1, 0, 0, 9_800_000, null, tr[0]),
    mk(8, "Sort", "Sort [order_id ASC NULLS FIRST], false, 0", t * 0.03, 0, 0, 0),
    mk(9, "Exchange", "Exchange hashpartitioning(order_id, 200)", t * 0.02, q.shuffleWriteBytes * 0.2, 0, 0),
    mk(10, "Scan parquet", `FileScan parquet ${tr[1] ?? "sales.orders"}`, t * 0.03, 0, 0, 1_200_000, null, tr[1] ?? "sales.orders"),
  ];
  const edges = [
    [1, 0], [2, 1], [3, 2], [4, 3], [5, 4], [6, 5], [7, 6], [8, 4], [9, 8], [10, 9],
  ].map(([from, to]) => ({ from, to }));
  return { executionId: q.executionIds[0] ?? 0, description: q.sqlHead, submissionTime: q.submitted, completionTime: q.finished, jobs: [], nodes, edges, tablesRead: q.tablesRead, tablesWritten: q.tablesWritten, joins: q.joins };
}

