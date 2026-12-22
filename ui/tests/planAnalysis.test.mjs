import assert from "node:assert/strict";
import test from "node:test";
import { heavyPath, indexPlan, measured, rowChange, tracePlan } from "../src/components/planAnalysis.ts";

function op(id, timeMs = 0, rows = 0) {
  return { id, name: "Project", heat: { timeMs, rows, shuffleBytes: 0, spillBytes: 0 } };
}

function plan(nodes, edges) {
  return indexPlan({ nodes, edges: edges.map(([from, to]) => ({ from, to })) });
}

test("reference shared input once, follow all branches, exclude unrelated consumers", () => {
  const p = plan([op(0, 2), op(1, 10), op(2, 3), op(3), op(4, 7)],
    [[0, 1], [0, 2], [1, 3], [2, 3], [0, 4]]);
  assert.equal(heavyPath(p, "timeMs").total, 12);
  assert.deepEqual([...heavyPath(p, "timeMs").nodeIds], [3, 1, 0]);
  assert.equal(tracePlan(p, 3, "inputs").edgeIndices.size, 4);
  assert.deepEqual([...tracePlan(p, 1, "outputs").nodeIds], [1, 3]);
});

test("one unit per path and no invented route for missing measurements", () => {
  const p = plan([op(0, 5_000_000, 1), op(1, 0, 2), op(2)], [[0, 2], [1, 2]]);
  assert.deepEqual([...heavyPath(p, "rows").nodeIds], [2, 1]);
  assert.equal(heavyPath(p, "spillBytes").nodeIds.size, 0);
  assert.equal(measured({ ...op(0), measured: { rows: true } }, "rows"), true);
});

test("cycle and disconnected edge references disable path analysis", () => {
  for (const edges of [[[0, 1], [1, 0]], [[0, 3]]]) {
    const p = plan([op(0, 42), op(1, 50), op(2, 80)], edges);
    assert.equal(p.valid, false);
    assert.equal(heavyPath(p, "timeMs").nodeIds.size, 0);
  }
});

test("join expansion requires both input measurements", () => {
  const join = { ...op(2, 10, 60), name: "SortMergeJoin" };
  const p = plan([op(0, 1, 10), op(1, 1, 20), join], [[0, 2], [1, 2]]);
  assert.deepEqual(rowChange(p, join), { join: true, base: 20, ratio: 3 });
  p.nodes.get(0).measured = { rows: false };
  assert.equal(rowChange(p, join), null);
});

test("a deep chain needs no recursion and includes zero-weight endpoints", () => {
  const nodes = Array.from({length: 15000}, (_, i) => op(i, i === 123 ? 12 : 0));
  const p = plan(nodes, nodes.slice(1).map(n => [n.id - 1, n.id]));
  assert.equal(heavyPath(p, "timeMs").nodeIds.size, nodes.length);
});
