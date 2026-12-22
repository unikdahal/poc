import type { PlanGraph, PlanNode } from "../api";

type Metric = keyof PlanNode["heat"];

export function measured(n: PlanNode, metric: Metric) {
  return n.measured?.[metric] ?? n.heat[metric] > 0;
}

export function indexPlan(graph: PlanGraph) {
  const nodes = new Map<number, PlanNode>();
  const inputs = new Map<number, number[]>(), outputs = new Map<number, number[]>();
  let invalid = false;
  for (const n of graph.nodes) {
    if (n.isCluster) continue;
    if (nodes.has(n.id)) invalid = true;
    nodes.set(n.id, n);
    inputs.set(n.id, []);
    outputs.set(n.id, []);
  }
  graph.edges.forEach(({ from, to }, i) => {
    if (!nodes.has(from) || !nodes.has(to)) { invalid = true; return; }
    inputs.get(to)!.push(i);
    outputs.get(from)!.push(i);
  });
  const pending = new Map<number, number>();
  const order: number[] = [];
  for (const [id, list] of inputs) {
    pending.set(id, list.length);
    if (!list.length) order.push(id);
  }
  for (let i = 0; i < order.length; i++) {
    for (const edge of outputs.get(order[i])!) {
      const to = graph.edges[edge].to;
      const d = pending.get(to)! - 1;
      pending.set(to, d);
      if (!d) order.push(to);
    }
  }
  return { nodes, inputs, outputs, order, edges: graph.edges, valid: !invalid && order.length === nodes.size };
}

export type PlanIndex = ReturnType<typeof indexPlan>;

// The heaviest source-to-sink route under one recorded metric. Timers can
// overlap and describe parallel tasks, so this is not wall-clock latency.
export function heavyPath(index: PlanIndex, by: Metric) {
  const nodeIds = new Set<number>(), edgeIndices = new Set<number>();
  const empty = { nodeIds, edgeIndices, total: 0 };
  if (!index.valid) return empty;
  const scores = new Map<number, number>();
  const prev = new Map<number, number>();
  let sink: number | undefined, total = 0;
  for (const id of index.order) {
    let best = -1;
    for (const i of index.inputs.get(id)!) {
      const score = scores.get(index.edges[i].from)!;
      if (score > best) { best = score; prev.set(id, i); }
    }
    const n = index.nodes.get(id)!;
    const score = Math.max(0, best) + (measured(n, by) ? Math.max(0, n.heat[by]) : 0);
    scores.set(id, score);
    if (!index.outputs.get(id)!.length && score > total) { sink = id; total = score; }
  }
  while (sink != null) {
    nodeIds.add(sink);
    const i = prev.get(sink);
    if (i == null) break;
    edgeIndices.add(i);
    sink = index.edges[i].from;
  }
  return { nodeIds, edgeIndices, total };
}

export function tracePlan(index: PlanIndex, start: number, direction: "inputs" | "outputs") {
  const nodeIds = new Set([start]), edgeIndices = new Set<number>();
  for (const id of nodeIds) {
    for (const i of index[direction].get(id) ?? []) {
      edgeIndices.add(i);
      nodeIds.add(direction === "inputs" ? index.edges[i].from : index.edges[i].to);
    }
  }
  return { nodeIds, edgeIndices };
}

// Only compare recorded immediate inputs. Inferring through a filter,
// aggregation or an unrelated subquery would produce a misleading ratio.
export function rowChange(index: PlanIndex, n: PlanNode) {
  if (!index.valid || !measured(n, "rows")) return null;
  const edges = index.inputs.get(n.id) ?? [];
  const join = /join/i.test(n.name);
  if (edges.length !== (join ? 2 : 1)) return null;
  const inputs = edges.map(i => index.nodes.get(index.edges[i].from)!);
  if (inputs.some(x => !measured(x, "rows") || /subquery/i.test(x.name))) return null;
  const base = Math.max(...inputs.map(x => x.heat.rows));
  if (base <= 0) return null;
  return { join, base, ratio: n.heat.rows / base };
}
