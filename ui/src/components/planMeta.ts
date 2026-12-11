import type { PlanGraph, PlanNode } from "../api";
import { bytes, ms, tableName } from "../format";

export type HeatBy = "timeMs" | "spillBytes" | "shuffleBytes" | "rows";

export type OpCategory =
  | "native"
  | "transition"
  | "scan"
  | "shuffle"
  | "join"
  | "agg"
  | "sort"
  | "write"
  | "other";

export interface OpMeta {
  category: OpCategory;
  badge: string;
  accent: string;
  isNative: boolean;
  isTransition: boolean;
}

export interface ParsedMetric {
  headline: string;
  total: string | null;
  min: string | null;
  med: string | null;
  max: string | null;
  maxLocation: string | null;
  skewRatio: number | null;
}

export function classifyOperator(node: PlanNode): OpMeta {
  const name = node.name;
  const lower = name.toLowerCase();

  if (
    lower.includes("columnartorow") ||
    lower.includes("rowtocolumnar") ||
    lower.includes("sparktocolumnar") ||
    lower === "cometcollectlimit"
  ) {
    return {
      category: "transition",
      badge: lower.includes("comet") ? "JVM↔NATIVE" : "COL↔ROW",
      accent: "#d97706",
      isNative: false,
      isTransition: true,
    };
  }

  if (lower.startsWith("comet")) {
    return {
      category: "native",
      badge: "COMET",
      accent: "#059669",
      isNative: true,
      isTransition: false,
    };
  }

  if (
    lower.includes("scan") ||
    lower === "range" ||
    lower.includes("inmemorytable") ||
    lower.includes("localtablescan")
  ) {
    return {
      category: "scan",
      badge: "SCAN",
      accent: "#0284c7",
      isNative: false,
      isTransition: false,
    };
  }

  if (
    lower.includes("exchange") ||
    lower.includes("shuffleread") ||
    lower.includes("shufflereader")
  ) {
    return {
      category: "shuffle",
      badge: lower.includes("broadcast") ? "BCAST" : "SHUFFLE",
      accent: "#ea580c",
      isNative: false,
      isTransition: false,
    };
  }

  if (lower.includes("join") || lower.includes("cartesian")) {
    return {
      category: "join",
      badge: "JOIN",
      accent: "#7c3aed",
      isNative: false,
      isTransition: false,
    };
  }

  if (
    lower.includes("aggregate") ||
    lower.includes("window") ||
    lower.includes("expand") ||
    lower.includes("generate")
  ) {
    return {
      category: "agg",
      badge: "AGG",
      accent: "#4f46e5",
      isNative: false,
      isTransition: false,
    };
  }

  if (lower.includes("sort") || lower.includes("takeordered")) {
    return {
      category: "sort",
      badge: "SORT",
      accent: "#0891b2",
      isNative: false,
      isTransition: false,
    };
  }

  if (
    lower.includes("insertinto") ||
    lower.includes("appenddata") ||
    lower.includes("overwrite") ||
    lower.includes("writefiles") ||
    lower.includes("saveinto") ||
    lower.includes("createdatasource")
  ) {
    return {
      category: "write",
      badge: "WRITE",
      accent: "#e11d48",
      isNative: false,
      isTransition: false,
    };
  }

  return {
    category: "other",
    badge: "",
    accent: "#64748b",
    isNative: false,
    isTransition: false,
  };
}

export function compactCount(n: number): string {
  const a = Math.abs(n);
  if (a >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(a >= 10_000_000_000 ? 1 : 2)}B`;
  if (a >= 1_000_000) return `${(n / 1_000_000).toFixed(a >= 10_000_000 ? 1 : 2)}M`;
  if (a >= 1_000) return `${(n / 1_000).toFixed(a >= 10_000 ? 0 : 1)}K`;
  return String(Math.round(n));
}

export function compactMs(x: number): string {
  const a = Math.abs(x);
  if (a < 1000) return `${Math.round(x)}ms`;
  if (a < 60_000) return `${(x / 1000).toFixed(a < 10_000 ? 1 : 0)}s`;
  if (a < 3_600_000) {
    const m = Math.floor(a / 60_000);
    const s = Math.round((a % 60_000) / 1000);
    return s > 0 ? `${m}m ${s}s` : `${m}m`;
  }
  const h = Math.floor(a / 3_600_000);
  const m = Math.round((a % 3_600_000) / 60_000);
  return m > 0 ? `${h}h ${m}m` : `${h}h`;
}

export function compactBytes(b: number): string {
  return bytes(b).replace(" KiB", "K").replace(" MiB", "M").replace(" GiB", "G").replace(" TiB", "T").replace(" B", "B");
}

export function fmtHeatCompact(k: HeatBy, v: number): string {
  if (k === "timeMs") return compactMs(v);
  if (k === "rows") return `${compactCount(v)} rows`;
  return bytes(v);
}

export function fmtHeatFull(k: HeatBy, v: number): string {
  if (k === "timeMs") return ms(v);
  if (k === "rows") return `${v.toLocaleString()} rows`;
  return bytes(v);
}

/** Extract a concise, high-signal 1-line subtitle from the node's table or description. */
export function extractSubtitle(node: PlanNode): string {
  if (node.table) return tableName(node.table);
  const desc = (node.desc ?? "").trim();
  if (!desc) return "";

  const lower = node.name.toLowerCase();

  if (lower.includes("exchange")) {
    const m = desc.match(/(hashpartitioning|rangepartitioning|RoundRobinPartitioning|SinglePartition|HashedRelationBroadcastMode)\s*(\([^)]*\))?/i);
    if (m) {
      const text = `${m[1]}${m[2] ?? ""}`;
      return text.length > 36 ? text.slice(0, 35) + "…" : text;
    }
  }

  if (lower.includes("join")) {
    const typeMatch = desc.match(/\b(Inner|LeftOuter|RightOuter|FullOuter|LeftSemi|LeftAnti|Cross|ExistenceJoin)\b/i);
    const keysMatch = desc.match(/\[([^\]]+)\]/);
    const parts: string[] = [];
    if (typeMatch) parts.push(typeMatch[1]);
    if (keysMatch) {
      const k = keysMatch[1].replace(/#\d+/g, "").trim();
      parts.push(k.length > 24 ? k.slice(0, 23) + "…" : k);
    }
    if (parts.length > 0) return parts.join(" · ");
  }

  if (lower.includes("aggregate")) {
    const partial = desc.includes("partial_") ? "partial · " : "";
    const keysMatch = desc.match(/keys=\[([^\]]*)\]/);
    if (keysMatch) {
      const k = keysMatch[1].replace(/#\d+/g, "").trim();
      const label = k ? `${partial}by ${k}` : `${partial}global`;
      return label.length > 36 ? label.slice(0, 35) + "…" : label;
    }
  }

  if (lower.includes("sort")) {
    const keysMatch = desc.match(/\[([^\]]+)\]/);
    if (keysMatch) {
      const k = keysMatch[1].replace(/#\d+/g, "").replace(/\s+NULLS\s+(FIRST|LAST)/gi, "").trim();
      return k.length > 36 ? k.slice(0, 35) + "…" : k;
    }
  }

  if (lower.includes("filter")) {
    const body = desc.replace(/^Filter\s*/i, "").replace(/#\d+/g, "").trim();
    if (body) return body.length > 36 ? body.slice(0, 35) + "…" : body;
  }

  if (lower.includes("scan")) {
    const m = desc.match(/(?:FileScan|BatchScan|CometScan)\s+\S+\s+([^\s[\]]+)/i);
    if (m) return tableName(m[1]);
  }

  const stripped = desc.startsWith(node.name) ? desc.slice(node.name.length).replace(/^[\s(:]+/, "") : desc;
  const cleaned = stripped.replace(/#\d+/g, "").replace(/\s+/g, " ").trim();
  if (!cleaned) return "";
  return cleaned.length > 36 ? cleaned.slice(0, 35) + "…" : cleaned;
}

/** Parse a scalar Spark metric token like "12.4 s", "450 ms", "1.2 GiB", "9,800" into a comparable number. */
function parseNumericUnit(raw: string): { value: number; unit: string } | null {
  const s = raw.trim().replace(/,/g, "");
  const m = s.match(/^(-?\d+(?:\.\d+)?)\s*([a-zA-Z]+)?$/);
  if (!m) return null;
  const n = parseFloat(m[1]);
  if (Number.isNaN(n)) return null;
  const u = (m[2] ?? "").toLowerCase();
  if (u === "ms") return { value: n, unit: "time" };
  if (u === "s") return { value: n * 1000, unit: "time" };
  if (u === "m" || u === "min") return { value: n * 60_000, unit: "time" };
  if (u === "h") return { value: n * 3_600_000, unit: "time" };
  if (u === "b") return { value: n, unit: "bytes" };
  if (u === "kib" || u === "kb") return { value: n * 1024, unit: "bytes" };
  if (u === "mib" || u === "mb") return { value: n * 1024 ** 2, unit: "bytes" };
  if (u === "gib" || u === "gb") return { value: n * 1024 ** 3, unit: "bytes" };
  if (u === "tib" || u === "tb") return { value: n * 1024 ** 4, unit: "bytes" };
  return { value: n, unit: u || "count" };
}

/**
 * Parse Spark's metric value strings such as:
 * "total (min, med, max (stageId: taskId))\n12.4 s (120 ms, 450 ms, 3.8 s (stage 12.0: task 401))"
 */
export function parseMetricDistribution(raw: string | null): ParsedMetric {
  if (!raw) {
    return { headline: "–", total: null, min: null, med: null, max: null, maxLocation: null, skewRatio: null };
  }
  const lines = raw.split("\n").map((l) => l.trim()).filter(Boolean);
  const valLine = lines[lines.length - 1] ?? raw.trim();

  // Pattern: "<total> (<min>, <med>, <max> (<stage ...>))" or "(<min>, <med>, <max>)"
  const distMatch = valLine.match(
    /^(?:([^(]+?)\s*)?\(\s*([^,()]+?)\s*,\s*([^,()]+?)\s*,\s*([^()]+?)(?:\s*\(([^)]+)\))?\s*\)$/,
  );
  if (distMatch) {
    const total = distMatch[1]?.trim() || null;
    const min = distMatch[2].trim();
    const med = distMatch[3].trim();
    const max = distMatch[4].trim();
    const maxLocation = distMatch[5]?.trim() || null;
    const pMed = parseNumericUnit(med);
    const pMax = parseNumericUnit(max);
    let skewRatio: number | null = null;
    if (pMed && pMax && pMed.unit === pMax.unit && pMed.value > 0 && pMax.value > pMed.value) {
      skewRatio = pMax.value / pMed.value;
    }
    return {
      headline: total ?? max,
      total,
      min,
      med,
      max,
      maxLocation,
      skewRatio,
    };
  }

  return {
    headline: valLine,
    total: valLine,
    min: null,
    med: null,
    max: null,
    maxLocation: null,
    skewRatio: null,
  };
}

/** Return the worst task skew ratio (max/med >= 3) across a node's metrics, if any. */
export function nodeSkewRatio(node: PlanNode): number | null {
  let worst: number | null = null;
  for (const m of node.metrics) {
    const p = parseMetricDistribution(m.value);
    if (p.skewRatio != null && p.skewRatio >= 3) {
      if (worst == null || p.skewRatio > worst) worst = p.skewRatio;
    }
  }
  return worst;
}

/**
 * Compute the heaviest path through the DAG by `heat[by]` (tie-breaking on `timeMs`).
 * Returns sets of node IDs and edge indices on the critical path.
 */
export function computeCriticalPath(
  graph: PlanGraph,
  by: HeatBy,
): { nodeIds: Set<number>; edgeIndices: Set<number> } {
  const byId = new Map<number, PlanNode>();
  for (const n of graph.nodes) byId.set(n.id, n);

  const outgoing = new Map<number, { to: number; edgeIdx: number }[]>();
  const indeg = new Map<number, number>();
  for (const n of graph.nodes) {
    if (!n.isCluster) indeg.set(n.id, 0);
  }
  graph.edges.forEach((e, idx) => {
    const list = outgoing.get(e.from) ?? [];
    list.push({ to: e.to, edgeIdx: idx });
    outgoing.set(e.from, list);
    indeg.set(e.to, (indeg.get(e.to) ?? 0) + 1);
  });

  const weight = (id: number) => {
    const n = byId.get(id);
    if (!n || n.isCluster) return 0;
    const primary = n.heat[by];
    return primary > 0 ? primary * 1000 + n.heat.timeMs * 0.001 : n.heat.timeMs * 0.001 + 1e-6;
  };

  // Kahn's topological sort
  const queue: number[] = [];
  for (const [id, d] of indeg.entries()) {
    if (d === 0) queue.push(id);
  }
  const order: number[] = [];
  while (queue.length > 0) {
    const u = queue.shift()!;
    order.push(u);
    for (const { to } of outgoing.get(u) ?? []) {
      const nd = (indeg.get(to) ?? 1) - 1;
      indeg.set(to, nd);
      if (nd === 0) queue.push(to);
    }
  }

  const best = new Map<number, number>();
  const prev = new Map<number, { from: number; edgeIdx: number }>();
  for (const u of order) {
    const cur = best.get(u) ?? weight(u);
    if (!best.has(u)) best.set(u, cur);
    for (const { to, edgeIdx } of outgoing.get(u) ?? []) {
      const cand = cur + weight(to);
      if (cand > (best.get(to) ?? -1)) {
        best.set(to, cand);
        prev.set(to, { from: u, edgeIdx });
      }
    }
  }

  let endNode: number | null = null;
  let endScore = -1;
  for (const [id, score] of best.entries()) {
    if (score > endScore) {
      endScore = score;
      endNode = id;
    }
  }

  const nodeIds = new Set<number>();
  const edgeIndices = new Set<number>();
  let cur = endNode;
  const guard = new Set<number>();
  while (cur != null && !guard.has(cur)) {
    guard.add(cur);
    nodeIds.add(cur);
    const p = prev.get(cur);
    if (!p) break;
    edgeIndices.add(p.edgeIdx);
    cur = p.from;
  }

  return { nodeIds, edgeIndices };
}

/** Build a smooth rounded-corner SVG path from orthogonal polyline points. */
export function roundedOrthogonalPath(pts: [number, number][], radius = 8): string {
  if (pts.length === 0) return "";
  if (pts.length === 1) return `M ${pts[0][0]} ${pts[0][1]}`;
  if (pts.length === 2) return `M ${pts[0][0]} ${pts[0][1]} L ${pts[1][0]} ${pts[1][1]}`;

  const cmds: string[] = [`M ${pts[0][0]} ${pts[0][1]}`];
  for (let i = 1; i < pts.length - 1; i++) {
    const [x0, y0] = pts[i - 1];
    const [x1, y1] = pts[i];
    const [x2, y2] = pts[i + 1];
    const d1 = Math.hypot(x1 - x0, y1 - y0);
    const d2 = Math.hypot(x2 - x1, y2 - y1);
    const r = Math.min(radius, d1 / 2, d2 / 2);
    if (r < 1) {
      cmds.push(`L ${x1} ${y1}`);
      continue;
    }
    const ax = x1 - ((x1 - x0) / d1) * r;
    const ay = y1 - ((y1 - y0) / d1) * r;
    const bx = x1 + ((x2 - x1) / d2) * r;
    const by = y1 + ((y2 - y1) / d2) * r;
    cmds.push(`L ${ax} ${ay} Q ${x1} ${y1} ${bx} ${by}`);
  }
  const last = pts[pts.length - 1];
  cmds.push(`L ${last[0]} ${last[1]}`);
  return cmds.join(" ");
}

/** Midpoint of the longest segment of an edge polyline (best place for an edge volume pill). */
export function edgeLabelAnchor(pts: [number, number][]): [number, number] | null {
  if (pts.length < 2) return null;
  let bestLen = -1;
  let bestMid: [number, number] = [(pts[0][0] + pts[1][0]) / 2, (pts[0][1] + pts[1][1]) / 2];
  for (let i = 0; i < pts.length - 1; i++) {
    const [x0, y0] = pts[i];
    const [x1, y1] = pts[i + 1];
    const len = Math.hypot(x1 - x0, y1 - y0);
    if (len > bestLen) {
      bestLen = len;
      bestMid = [(x0 + x1) / 2, (y0 + y1) / 2];
    }
  }
  return bestLen >= 28 ? bestMid : null;
}
