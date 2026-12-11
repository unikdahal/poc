import { useEffect, useMemo, useState } from "react";
import ELK from "elkjs/lib/elk.bundled.js";
import type { PlanGraph, PlanNode } from "../api";
import { bytes, count, heat, ms } from "../format";

type HeatBy = "timeMs" | "spillBytes" | "shuffleBytes" | "rows";
const HEAT_LABEL: Record<HeatBy, string> = { timeMs: "Time", spillBytes: "Spill", shuffleBytes: "Shuffle", rows: "Rows out" };
const fmtHeat = (k: HeatBy, v: number) => (k === "timeMs" ? ms(v) : k === "rows" ? count(v) : bytes(v));

interface Placed {
  id: number;
  x: number;
  y: number;
  w: number;
  h: number;
  node: PlanNode;
}

const NODE_W = 200;
const NODE_H = 46;
const elk = new ELK();

export function QueryGraph({ graph, onStage }: { graph: PlanGraph; onStage: (s: string) => void }) {
  const [by, setBy] = useState<HeatBy>("timeMs");
  const [placed, setPlaced] = useState<{ nodes: Placed[]; clusters: Placed[]; edges: { pts: [number, number][] }[]; w: number; h: number } | null>(null);
  const [sel, setSel] = useState<PlanNode | null>(null);

  const max = useMemo(() => Math.max(1, ...graph.nodes.filter((n) => !n.isCluster).map((n) => n.heat[by])), [graph, by]);

  useEffect(() => {
    const children = graph.nodes.filter((n) => n.isCluster || n.cluster == null);
    const elkNode = (n: PlanNode): Record<string, unknown> =>
      n.isCluster
        ? {
            id: String(n.id),
            layoutOptions: { "elk.padding": "[top=26,left=10,bottom=10,right=10]" },
            children: graph.nodes.filter((c) => c.cluster === n.id).map(elkNode),
          }
        : { id: String(n.id), width: NODE_W, height: NODE_H };
    const g = {
      id: "root",
      layoutOptions: {
        "elk.algorithm": "layered",
        "elk.direction": "DOWN",
        "elk.hierarchyHandling": "INCLUDE_CHILDREN",
        "elk.layered.spacing.nodeNodeBetweenLayers": "34",
        "elk.spacing.nodeNode": "22",
        "elk.edgeRouting": "ORTHOGONAL",
      },
      children: children.map(elkNode),
      edges: graph.edges.map((e, i) => ({ id: `e${i}`, sources: [String(e.from)], targets: [String(e.to)] })),
    };
    let live = true;
    elk
      .layout(g as never)
      .then((res: unknown) => {
        if (!live) return;
        const byId = new Map(graph.nodes.map((n) => [String(n.id), n]));
        const nodes: Placed[] = [];
        const clusters: Placed[] = [];
        const abs = new Map<string, [number, number]>();
        const walk = (n: { id: string; x?: number; y?: number; width?: number; height?: number; children?: unknown[] }, ox: number, oy: number) => {
          const x = ox + (n.x ?? 0);
          const y = oy + (n.y ?? 0);
          abs.set(n.id, [x, y]);
          const pn = byId.get(n.id);
          if (pn) (pn.isCluster ? clusters : nodes).push({ id: pn.id, x, y, w: n.width ?? 0, h: n.height ?? 0, node: pn });
          for (const c of (n.children ?? []) as (typeof n)[]) walk(c, x, y);
        };
        const r = res as { width: number; height: number; children: never[]; edges?: { container?: string; sections?: { startPoint: { x: number; y: number }; endPoint: { x: number; y: number }; bendPoints?: { x: number; y: number }[] }[] }[] };
        for (const c of r.children) walk(c, 0, 0);
        // edges may be nested in containers: collect all
        const edges: { pts: [number, number][] }[] = [];
        const collect = (n: { id?: string; edges?: typeof r.edges; children?: unknown[] }) => {
          const [ox, oy] = n.id && abs.has(n.id) ? abs.get(n.id)! : [0, 0];
          for (const e of n.edges ?? [])
            for (const s of e.sections ?? [])
              edges.push({ pts: [s.startPoint, ...(s.bendPoints ?? []), s.endPoint].map((p) => [p.x + ox, p.y + oy] as [number, number]) });
          for (const c of (n.children ?? []) as (typeof n)[]) collect(c);
        };
        collect(r as never);
        setPlaced({ nodes, clusters, edges, w: r.width, h: r.height });
      })
      .catch(() => setPlaced(null));
    return () => {
      live = false;
    };
  }, [graph]);

  return (
    <div className="flex gap-6 items-start">
      <div className="flex-1 min-w-0">
        <div className="flex flex-wrap items-center gap-1 mb-3 text-[13px] whitespace-nowrap" role="radiogroup" aria-label="Colour operators by">
          <span className="text-mist mr-2">Colour by</span>
          {(Object.keys(HEAT_LABEL) as HeatBy[]).map((k) => (
            <button
              key={k}
              role="radio"
              aria-checked={by === k}
              onClick={() => setBy(k)}
              className={`px-2.5 py-1 rounded ${by === k ? "bg-steel-2 text-ink" : "text-mist hover:text-ink"}`}
            >
              {HEAT_LABEL[k]}
            </button>
          ))}
          <span className="ml-4 inline-flex items-center gap-2 text-mist">
            none
            <span aria-hidden className="inline-block w-24 h-2 rounded-sm" style={{ background: `linear-gradient(90deg, ${heat(0)}, ${heat(0.5)}, ${heat(1)})` }} />
            {fmtHeat(by, max)}
          </span>
        </div>
        <div className="overflow-auto border border-steel-2 rounded-md bg-[var(--color-steel-1)] max-h-[72vh]">
          {!placed ? (
            <div className="p-8 text-mist">Laying out the plan…</div>
          ) : (
            <svg width={placed.w + 20} height={placed.h + 20} className="block" role="img" aria-label="Physical plan">
              <defs>
                <marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
                  <path d="M0,0 L8,4 L0,8 z" fill="var(--color-faint)" />
                </marker>
              </defs>
              <g transform="translate(10,10)">
                {placed.clusters.map((c) => (
                  <g key={c.id}>
                    <rect x={c.x} y={c.y} width={c.w} height={c.h} rx={6} fill="none" stroke="var(--color-faint)" strokeDasharray="4 3" />
                    <text x={c.x + 10} y={c.y + 17} fill="var(--color-mist)" fontSize={12}>
                      {c.node.name} {c.node.heat.timeMs > 0 ? `(${ms(c.node.heat.timeMs)})` : ""}
                    </text>
                  </g>
                ))}
                {placed.edges.map((e, i) => (
                  <polyline key={i} points={e.pts.map((p) => p.join(",")).join(" ")} fill="none" stroke="var(--color-faint)" strokeWidth={1.2} markerEnd="url(#arrow)" />
                ))}
                {placed.nodes.map((p) => {
                  const v = p.node.heat[by];
                  const t = v > 0 ? 0.15 + 0.85 * Math.sqrt(v / max) : 0;
                  const fill = v > 0 ? heat(t) : "var(--color-steel-0)";
                  const light = t > 0.55; // white text on the hot end
                  const selected = sel?.id === p.id;
                  return (
                    <g
                      key={p.id}
                      transform={`translate(${p.x},${p.y})`}
                      className="cursor-pointer"
                      onClick={() => setSel(p.node)}
                      tabIndex={0}
                      role="button"
                      aria-label={`${p.node.name}: ${fmtHeat(by, v)}`}
                      onKeyDown={(e) => e.key === "Enter" && setSel(p.node)}
                    >
                      <rect width={p.w} height={p.h} rx={4} fill={fill} stroke={selected ? "var(--color-ink)" : v > 0 ? "rgba(20,24,33,0.12)" : "var(--color-steel-3)"} strokeWidth={selected ? 2 : 1} />
                      <text x={10} y={19} fontSize={12.5} fontWeight={500} fill={light && v > 0 ? "#ffffff" : v > 0 ? "#141821" : "var(--color-ink)"}>
                        {p.node.name.length > 26 ? p.node.name.slice(0, 25) + "…" : p.node.name}
                      </text>
                      <text x={10} y={36} fontSize={12} fill={light && v > 0 ? "rgba(255,255,255,0.85)" : v > 0 ? "#4a5263" : "var(--color-mist)"}>
                        {v > 0 ? fmtHeat(by, v) : p.node.table ?? ""}
                      </text>
                    </g>
                  );
                })}
              </g>
            </svg>
          )}
        </div>
      </div>
      <aside className="w-[300px] shrink-0 sticky top-6" aria-live="polite">
        {sel ? (
          <div>
            <h3 className="font-medium text-[15px] mb-1">{sel.name}</h3>
            {sel.table && <p className="text-mist mb-2">Table {sel.table}</p>}
            {sel.stages.length > 0 && (
              <p className="mb-3 text-mist">
                Ran in{" "}
                {sel.stages.map((s, i) => (
                  <span key={s}>
                    {i > 0 && ", "}
                    <button className="text-cool hover:underline" onClick={() => onStage(s)}>
                      stage {s}
                    </button>
                  </span>
                ))}
              </p>
            )}
            <table className="grid-table text-[13px]">
              <tbody>
                {sel.metrics.map((m) => (
                  <tr key={m.name}>
                    <td className="text-mist">{m.name}</td>
                    <td className="r num whitespace-pre-line">{m.value?.split("\n").pop() ?? "–"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <details className="mt-3">
              <summary className="cursor-pointer text-mist">Operator details</summary>
              <pre className="code whitespace-pre-wrap break-all mt-2 text-mist">{sel.desc}</pre>
            </details>
          </div>
        ) : (
          <p className="text-mist">Select an operator to see its metrics and the stages it ran in.</p>
        )}
      </aside>
    </div>
  );
}
