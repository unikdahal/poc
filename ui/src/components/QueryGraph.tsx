import { heavyPath, measured, tracePlan, type PlanIndex } from "./planAnalysis";
import { SearchInput } from "./SearchInput";
import { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import ELK from "elkjs/lib/elk.bundled.js";
import type { PlanGraph, PlanNode } from "../api";
import { bytes, count, heat, ms, tableName } from "../format";
import {
  classifyOperator,
  compactBytes,
  compactCount,
  compactMs,
  edgeLabelAnchor,
  extractSubtitle,
  fmtHeatCompact,
  fmtHeatFull,
  nodeSkewRatio,
  parseMetricDistribution,
  roundedOrthogonalPath,
  type HeatBy,
  type OpMeta,
} from "./planMeta";

const HEAT_LABEL: Record<HeatBy, string> = {
  timeMs: "Time",
  spillBytes: "Spill",
  shuffleBytes: "Shuffle",
  rows: "Rows out",
};

interface PlacedNode {
  id: number;
  x: number;
  y: number;
  w: number;
  h: number;
  node: PlanNode;
}

interface PlacedEdge {
  index: number;
  from: number;
  to: number;
  pts: [number, number][];
}

interface LayoutResult {
  nodes: PlacedNode[];
  clusters: PlacedNode[];
  edges: PlacedEdge[];
  w: number;
  h: number;
}

interface NodeEnriched {
  meta: OpMeta;
  subtitle: string;
  skew: number | null;
  timeShare: number;
  metricsStrip: string;
}

const NODE_W = 268;
const NODE_H = 92;
const MIN_ZOOM = 0.02;
const MAX_ZOOM = 2.2;
const elk = new ELK();

function buildMetricsStrip(n: PlanNode): string {
  const parts: string[] = [];
  if (n.heat.timeMs > 0) parts.push(compactMs(n.heat.timeMs));
  if (n.heat.rows > 0) parts.push(`${compactCount(n.heat.rows)} rows`);
  if (n.heat.spillBytes > 0) parts.push(`${compactBytes(n.heat.spillBytes)} spill`);
  else if (n.heat.shuffleBytes > 0) parts.push(`${compactBytes(n.heat.shuffleBytes)} shuf`);
  return parts.join(" · ");
}

function edgeVolumeLabel(fromNode: PlanNode | undefined): string | null {
  if (!fromNode) return null;
  if (fromNode.heat.shuffleBytes > 0 && fromNode.heat.rows > 0) {
    return `${compactCount(fromNode.heat.rows)} · ${compactBytes(fromNode.heat.shuffleBytes)}`;
  }
  if (fromNode.heat.shuffleBytes > 0) return compactBytes(fromNode.heat.shuffleBytes);
  if (fromNode.heat.rows > 0) return `${compactCount(fromNode.heat.rows)} rows`;
  return null;
}

export function QueryGraph({
  graph, index, findings, onLayoutError,
  onStage,
  focusNodeId,
  focusNode,
}: {
  graph: PlanGraph;
  index: PlanIndex;
  findings: { id: number; title: string; detail: string }[];
  onLayoutError: () => void;
  onStage: (s: string) => void;
  focusNodeId?: number | null;
  focusNode?: { id: number; seq: number } | null;
}) {
  const uid = useId().replace(/:/g, "");
  const arrowId = `dag-arrow-${uid}`;
  const arrowHotId = `dag-arrow-hot-${uid}`;
  const shadowId = `dag-card-shadow-${uid}`;
  const cardClipId = `dag-card-clip-${uid}`;
  const [by, setBy] = useState<HeatBy>("timeMs");
  const [direction, setDirection] = useState<"DOWN" | "RIGHT">("DOWN");
  const [placed, setPlaced] = useState<LayoutResult | null>(null);
  const [selId, setSelId] = useState<number | null>(null);
  const [criticalOnly, setCriticalOnly] = useState(false);
  const [trace, setTrace] = useState<"inputs" | "outputs" | null>(null);
  const traced = useMemo(() => trace && selId != null ? tracePlan(index, selId, trace) : null, [index, selId, trace]);
  const [filterMode, setFilterMode] = useState<"all" | "spill" | "transition">("all");
  const [search, setSearch] = useState("");
  const [searchIdx, setSearchIdx] = useState(-1);
  const [expanded, setExpanded] = useState(false);
  const [showMinimap, setShowMinimap] = useState(true);
  const [inspectorOpen, setInspectorOpen] = useState(true);
  const [copiedDesc, setCopiedDesc] = useState(false);

  // Pan & zoom viewport state
  const [view, setView] = useState({ tx: 16, ty: 16, scale: 1 });
  const [dragging, setDragging] = useState(false);
  const viewportRef = useRef<HTMLDivElement | null>(null);
  const searchRef = useRef<HTMLInputElement | null>(null);
  const dragState = useRef<{ active: boolean; moved: boolean; sx: number; sy: number; tx: number; ty: number }>({
    active: false,
    moved: false,
    sx: 0,
    sy: 0,
    tx: 0,
    ty: 0,
  });

  const nonClusterNodes = useMemo(() => graph.nodes.filter((n) => !n.isCluster), [graph]);
  const nodeById = useMemo(() => new Map(graph.nodes.map((n) => [n.id, n])), [graph]);

  const clusterSizes = useMemo(() => {
    const sizes = new Map<number, number>();
    for (const n of nonClusterNodes) if (n.cluster != null) sizes.set(n.cluster, (sizes.get(n.cluster) ?? 0) + 1);
    return sizes;
  }, [nonClusterNodes]);

  const totalTimeMs = useMemo(
    () => nonClusterNodes.reduce((s, n) => s + Math.max(0, n.heat.timeMs), 0),
    [nonClusterNodes],
  );
  const maxHeat = useMemo(
    () => Math.max(1, ...nonClusterNodes.map((n) => n.heat[by])),
    [nonClusterNodes, by],
  );
  const maxEdgeRows = useMemo(
    () => Math.max(1, ...nonClusterNodes.map((n) => Math.max(n.heat.rows, n.heat.shuffleBytes > 0 ? 1000 : 0))),
    [nonClusterNodes],
  );

  // Precompute operator metadata, subtitles, skew, and metric summaries
  const enriched = useMemo(() => {
    const m = new Map<number, NodeEnriched>();
    for (const n of nonClusterNodes) {
      m.set(n.id, {
        meta: classifyOperator(n),
        subtitle: extractSubtitle(n),
        skew: nodeSkewRatio(n),
        timeShare: totalTimeMs > 0 ? n.heat.timeMs / totalTimeMs : 0,
        metricsStrip: buildMetricsStrip(n),
      });
    }
    return m;
  }, [nonClusterNodes, totalTimeMs]);

  const planStats = useMemo(() => {
    let spillNodes = 0;
    let totalSpill = 0;
    let totalShuffle = 0;
    let nativeCount = 0;
    let transitionCount = 0;
    let skewCount = 0;
    const stages = new Set<string>();
    for (const n of nonClusterNodes) {
      const info = enriched.get(n.id);
      if (n.heat.spillBytes > 0) {
        spillNodes++;
        totalSpill += n.heat.spillBytes;
      }
      totalShuffle += n.heat.shuffleBytes;
      if (info?.meta.isNative) nativeCount++;
      if (info?.meta.isTransition) transitionCount++;
      if (info?.skew != null) skewCount++;
      for (const s of n.stages) stages.add(s);
    }
    return {
      opCount: nonClusterNodes.length,
      clusterCount: graph.nodes.filter((n) => n.isCluster).length,
      spillNodes,
      totalSpill,
      totalShuffle,
      nativeCount,
      transitionCount,
      skewCount,
      stageCount: stages.size,
      hasComet: nativeCount > 0 || nonClusterNodes.some((n) => n.name.toLowerCase().includes("comet")),
    };
  }, [nonClusterNodes, graph.nodes, enriched]);

  const bottlenecks = useMemo(() => {
    return [...nonClusterNodes]
      .filter((n) => n.heat[by] > 0)
      .sort((a, b) => b.heat[by] - a.heat[by])
      .slice(0, 5);
  }, [nonClusterNodes, by]);

  const critical = useMemo(() => heavyPath(index, by), [index, by]);
  const activePath = traced ?? (criticalOnly && critical.total > 0 ? critical : null);

  const searchMatches = useMemo(() => {
    const q = search.trim().toLowerCase();
    if (!q) return [];
    return nonClusterNodes
      .filter(
        (n) =>
          n.name.toLowerCase().includes(q) ||
          n.desc.toLowerCase().includes(q) ||
          (n.table?.toLowerCase().includes(q) ?? false) ||
          n.stages.some((s) => s.toLowerCase().includes(q)),
      )
      .map((n) => n.id);
  }, [nonClusterNodes, search]);

  const searchMatchSet = useMemo(() => new Set(searchMatches), [searchMatches]);

  // Reset selection when switching queries
  useEffect(() => {
    setSelId(null); setTrace(null);
    setFilterMode("all");
    setSearch("");
    setSearchIdx(-1);
  }, [graph]);

  // ELK layout
  useEffect(() => {
    const children = graph.nodes.filter(n => n.isCluster || n.cluster == null);
    const members = new Map<number, PlanNode[]>();
    for (const n of graph.nodes) {
      if (n.cluster == null || n.isCluster) continue;
      if (!members.has(n.cluster)) members.set(n.cluster, []);
      members.get(n.cluster)!.push(n);
    }
    const elkNode = (n: PlanNode): Record<string, unknown> =>
      n.isCluster
        ? {
            id: String(n.id),
            layoutOptions: { "elk.padding": "[top=32,left=14,bottom=14,right=14]" },
            children: (members.get(n.id) ?? []).map(elkNode),
          }
        : { id: String(n.id), width: NODE_W, height: NODE_H };

    const g = {
      id: "root",
      layoutOptions: {
        "elk.algorithm": "layered",
        "elk.direction": direction,
        "elk.hierarchyHandling": "INCLUDE_CHILDREN",
        "elk.layered.spacing.nodeNodeBetweenLayers": direction === "DOWN" ? "48" : "60",
        "elk.spacing.nodeNode": "26",
        "elk.edgeRouting": "ORTHOGONAL",
        "elk.layered.crossingMinimization.strategy": "LAYER_SWEEP",
      },
      children: children.map(elkNode),
      edges: graph.edges.map((e, i) => ({
        id: `e${i}`,
        sources: [String(e.from)],
        targets: [String(e.to)],
      })),
    };

    let live = true;
    elk
      .layout(g as never)
      .then((res: unknown) => {
        if (!live) return;
        const byId = new Map(graph.nodes.map((n) => [String(n.id), n]));
        const nodes: PlacedNode[] = [];
        const clusters: PlacedNode[] = [];
        const abs = new Map<string, [number, number]>();

        const walk = (
          n: { id: string; x?: number; y?: number; width?: number; height?: number; children?: unknown[] },
          ox: number,
          oy: number,
        ) => {
          const x = ox + (n.x ?? 0);
          const y = oy + (n.y ?? 0);
          abs.set(n.id, [x, y]);
          const pn = byId.get(n.id);
          if (pn) {
            (pn.isCluster ? clusters : nodes).push({
              id: pn.id,
              x,
              y,
              w: n.width ?? 0,
              h: n.height ?? 0,
              node: pn,
            });
          }
          for (const c of (n.children ?? []) as (typeof n)[]) walk(c, x, y);
        };

        type ElkEdge = {
          id?: string;
          sources?: string[];
          targets?: string[];
          sections?: {
            startPoint: { x: number; y: number };
            endPoint: { x: number; y: number };
            bendPoints?: { x: number; y: number }[];
          }[];
        };
        const r = res as { width: number; height: number; children: never[]; edges?: ElkEdge[] };
        for (const c of r.children) walk(c, 0, 0);

        const edges: PlacedEdge[] = [];
        const collect = (n: { id?: string; edges?: ElkEdge[]; children?: unknown[] }) => {
          const [ox, oy] = n.id && abs.has(n.id) ? abs.get(n.id)! : [0, 0];
          for (const e of n.edges ?? []) {
            const idx = e.id?.startsWith("e") ? parseInt(e.id.slice(1), 10) : edges.length;
            const orig = graph.edges[idx];
            for (const s of e.sections ?? []) {
              edges.push({
                index: idx,
                from: orig?.from ?? Number(e.sources?.[0] ?? -1),
                to: orig?.to ?? Number(e.targets?.[0] ?? -1),
                pts: [s.startPoint, ...(s.bendPoints ?? []), s.endPoint].map(
                  (p) => [p.x + ox, p.y + oy] as [number, number],
                ),
              });
            }
          }
          for (const c of (n.children ?? []) as (typeof n)[]) collect(c);
        };
        collect(r as never);
        setPlaced({ nodes, clusters, edges, w: Math.max(1, r.width), h: Math.max(1, r.height) });
      })
      .catch(() => { if (live) onLayoutError(); });

    return () => {
      live = false;
    };
  }, [graph, direction]);

  // Fit entire graph nicely in viewport
  const fitToView = useCallback(
    (layout: LayoutResult | null = placed) => {
      const vp = viewportRef.current;
      if (!layout || !vp) return;
      const vw = vp.clientWidth || 800;
      const vh = vp.clientHeight || 560;
      const pad = 28;
      const sx = (vw - pad * 2) / layout.w;
      const sy = (vh - pad * 2) / layout.h;
      const scale = Math.max(MIN_ZOOM, Math.min(1, Math.min(sx, sy)));
      const tx = Math.max(pad, (vw - layout.w * scale) / 2);
      const ty = Math.max(pad, (vh - layout.h * scale) / 2);
      setView({ tx, ty, scale });
    },
    [placed],
  );

  // Refit on canvas resize, including inspector toggles and rotation.
  useEffect(() => {
    const vp = viewportRef.current;
    if (!vp || !placed) return;
    fitToView(placed);
    let w = vp.clientWidth, h = vp.clientHeight;
    const observer = new ResizeObserver(() => {
      if (vp.clientWidth === w && vp.clientHeight === h) return;
      w = vp.clientWidth;
      h = vp.clientHeight;
      fitToView(placed);
    });
    observer.observe(vp);
    return () => observer.disconnect();
  }, [placed, fitToView]);

  // Center viewport on a specific node ID
  const centerOnNode = useCallback(
    (id: number, minScale = 0.85) => {
      if (!placed || !viewportRef.current) return;
      const target = placed.nodes.find((n) => n.id === id);
      if (!target) return;
      const vw = viewportRef.current.clientWidth || 800;
      const vh = viewportRef.current.clientHeight || 560;
      const scale = Math.max(minScale, Math.min(1.15, view.scale));
      const cx = target.x + target.w / 2;
      const cy = target.y + target.h / 2;
      setView({
        tx: vw / 2 - cx * scale,
        ty: vh / 2 - cy * scale,
        scale,
      });
    },
    [placed, view.scale],
  );

  // External focusNode / focusNodeId prop support (e.g. clicking "Where the time went" in QueryProfile)
  const extFocusId = focusNode?.id ?? focusNodeId ?? null;
  const extFocusSeq = focusNode?.seq ?? 0;
  useEffect(() => {
    if (extFocusId == null) return;
    setTrace(null); setCriticalOnly(false); setFilterMode("all"); setSearch("");
    setSelId(extFocusId);
    setInspectorOpen(true);
    centerOnNode(extFocusId);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [extFocusId, extFocusSeq, placed]);

  // Keyboard shortcuts
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA") {
        if (e.key === "Escape") {
          (e.target as HTMLElement).blur();
          setSearch("");
        }
        return;
      }
      if (e.key === "/" && !e.ctrlKey && !e.metaKey && !e.altKey) {
        e.preventDefault();
        searchRef.current?.focus();
      } else if (e.key === "Escape") {
        setSelId(null); setTrace(null);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const zoomBy = useCallback((factor: number, clientX?: number, clientY?: number) => {
    const vp = viewportRef.current;
    if (!vp) return;
    const rect = vp.getBoundingClientRect();
    const px = clientX != null ? clientX - rect.left : rect.width / 2;
    const py = clientY != null ? clientY - rect.top : rect.height / 2;
    setView((prev) => {
      const nextScale = Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, prev.scale * factor));
      const ratio = nextScale / prev.scale;
      return {
        scale: nextScale,
        tx: px - (px - prev.tx) * ratio,
        ty: py - (py - prev.ty) * ratio,
      };
    });
  }, []);

  // Attach non-passive wheel listener so pointer-centered zoom prevents page scroll cleanly
  useEffect(() => {
    const vp = viewportRef.current;
    if (!vp) return;
    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      const factor = e.deltaY < 0 ? 1.12 : 1 / 1.12;
      zoomBy(factor, e.clientX, e.clientY);
    };
    vp.addEventListener("wheel", onWheel, { passive: false });
    return () => vp.removeEventListener("wheel", onWheel);
  }, [zoomBy]);

  const handleMouseDown = (e: React.MouseEvent<HTMLDivElement>) => {
    if (e.button !== 0) return;
    dragState.current = {
      active: true,
      moved: false,
      sx: e.clientX,
      sy: e.clientY,
      tx: view.tx,
      ty: view.ty,
    };
  };

  const handleMouseMove = (e: React.MouseEvent<HTMLDivElement>) => {
    const ds = dragState.current;
    if (!ds.active) return;
    const dx = e.clientX - ds.sx;
    const dy = e.clientY - ds.sy;
    if (!ds.moved && Math.hypot(dx, dy) > 4) {
      ds.moved = true;
      setDragging(true);
    }
    if (ds.moved) {
      setView((prev) => ({ ...prev, tx: ds.tx + dx, ty: ds.ty + dy }));
    }
  };

  const handleMouseUp = () => {
    dragState.current.active = false;
    setDragging(false);
  };

  const selectAndCenter = (id: number) => {
    setSelId(id);
    setInspectorOpen(true);
    centerOnNode(id);
  };

  const jumpSearch = (delta: number) => {
    if (searchMatches.length === 0) return;
    const next = searchIdx < 0 ? (delta < 0 ? searchMatches.length - 1 : 0) : (searchIdx + delta + searchMatches.length) % searchMatches.length;
    setSearchIdx(next);
    selectAndCenter(searchMatches[next]);
  };

  const selNode = selId != null ? nodeById.get(selId) ?? null : null;
  const selEnriched = selId != null ? enriched.get(selId) ?? null : null;

  // Determine whether a node is emphasized or dimmed by active filters
  const isNodeHighlighted = (id: number): boolean => {
    if (activePath) return activePath.nodeIds.has(id);
    if (search.trim()) return searchMatchSet.has(id);
    if (filterMode === "spill") return (nodeById.get(id)?.heat.spillBytes ?? 0) > 0;
    if (filterMode === "transition") return enriched.get(id)?.meta.isTransition ?? false;

    return true;
  };

  const hasActiveDimming = Boolean(search.trim()) || filterMode !== "all" || Boolean(activePath);

  // Minimap geometry
  const MINI_W = 168;
  const MINI_H = 112;
  const miniScale = placed ? Math.min((MINI_W - 12) / placed.w, (MINI_H - 12) / placed.h) : 1;

  return (
    <div className="space-y-2.5">
      {/* Top control bar */}
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12.5px]">
        <div className="flex flex-wrap items-center gap-1.5">
          {/* Heat metric selector */}
          <div
            className="inline-flex items-center rounded-md border border-steel-2 bg-steel-1 p-0.5"
            role="radiogroup"
            aria-label="Colour operators by"
          >
            {(Object.keys(HEAT_LABEL) as HeatBy[]).map((k) => (
              <button
                key={k}
                role="radio"
                aria-checked={by === k}
                onClick={() => { setBy(k); setCriticalOnly(false); }}
                className={`px-2.5 py-1 rounded text-[12px] font-medium transition-colors ${
                  by === k ? "bg-steel-0 text-ink shadow-xs" : "text-mist hover:text-ink"
                }`}
              >
                {HEAT_LABEL[k]}
              </button>
            ))}
          </div>

          {/* Heat ramp legend */}
          <span className="hidden sm:inline-flex items-center gap-1.5 text-[11.5px] text-mist ml-1">
            <span>0</span>
            <span
              aria-hidden
              className="inline-block w-16 h-2 rounded-full"
              style={{ background: `linear-gradient(90deg, ${heat(0)}, ${heat(0.5)}, ${heat(1)})` }}
            />
            <span className="num">{fmtHeatCompact(by, maxHeat)}</span>
          </span>

          {/* Critical path toggle */}
          <button
            disabled={!critical.total}
            aria-pressed={criticalOnly && critical.total > 0}
            onClick={() => { setTrace(null); setCriticalOnly(v => !v); setFilterMode("all"); setSearch(""); }}
            className={`px-2.5 py-1 rounded-md border text-[12px] font-medium transition-colors ${
              criticalOnly
                ? "border-[var(--color-line-heat)] bg-[var(--color-tint-heat)] text-[var(--color-heat-3)]"
                : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
            }`}
            title={critical.total ? "Highest sum of recorded values along a data flow path" : "No positive measurement for this metric"}
          >
            Heaviest path
          </button>

          {/* Spill filter (auto-shown when plan spills) */}
          {planStats.spillNodes > 0 && (
            <button
              onClick={() => { setTrace(null); setCriticalOnly(false); setSearch(""); setFilterMode(m => m === "spill" ? "all" : "spill"); }}
              className={`px-2.5 py-1 rounded-md border text-[12px] font-medium transition-colors ${
                filterMode === "spill"
                  ? "border-[var(--color-line-fail)] bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              Spills ({planStats.spillNodes})
            </button>
          )}

          {/* Columnar / Comet transition filter (auto-shown when present) */}
          {planStats.transitionCount > 0 && (
            <button
              onClick={() => { setTrace(null); setCriticalOnly(false); setSearch(""); setFilterMode(m => m === "transition" ? "all" : "transition"); }}
              className={`px-2.5 py-1 rounded-md border text-[12px] font-medium transition-colors ${
                filterMode === "transition"
                  ? "border-[var(--color-line-heat)] bg-[var(--color-tint-mark)] text-[var(--color-ink-mark)]"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              {planStats.hasComet ? "JVM↔Native" : "Col↔Row"} ({planStats.transitionCount})
            </button>
          )}
        </div>

        {/* Right controls: search, layout direction, zoom, inspector toggle */}
        <div className="flex flex-wrap items-center gap-1.5">
          <div className="relative flex items-center">
            <SearchInput
              key={graph.executionId}
              ref={searchRef}
              type="text"
              value={search}
              onCommit={(text) => {
                setTrace(null); setCriticalOnly(false); setFilterMode("all");
                setSearch(text);
                setSearchIdx(-1);
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter") jumpSearch(e.shiftKey ? -1 : 1);
              }}
              placeholder="Search plan… (/)"
              className="w-40 sm:w-48 pl-2.5 pr-14 py-1 text-[12px] rounded-md border border-steel-2 bg-steel-0 text-ink placeholder:text-faint focus:border-cool"
            />
            {search.trim() && (
              <div className="absolute right-1 flex items-center gap-0.5 text-[11px] text-mist">
                <span className="num px-1">
                  {searchMatches.length > 0 ? (searchIdx < 0 ? searchMatches.length : `${searchIdx + 1}/${searchMatches.length}`) : "0"}
                </span>
                <button
                  type="button"
                  onClick={() => jumpSearch(1)}
                  className="px-1 hover:text-ink"
                  title="Next match (Enter)"
                >
                  ↓
                </button>
              </div>
            )}
          </div>

          <button
            onClick={() => setDirection((d) => (d === "DOWN" ? "RIGHT" : "DOWN"))}
            className="px-2 py-1 rounded-md border border-steel-2 bg-steel-0 text-mist hover:text-ink text-[12px]"
            title="Toggle vertical / horizontal layout"
          >
            {direction === "DOWN" ? "↓ Vertical" : "→ Horizontal"}
          </button>

          <div className="inline-flex items-center rounded-md border border-steel-2 bg-steel-0 text-[12px] divide-x divide-steel-2">
            <button onClick={() => zoomBy(1 / 1.2)} className="px-2 py-1 text-mist hover:text-ink" title="Zoom out">
              −
            </button>
            <button
              onClick={() => fitToView()}
              className="px-2 py-1 num text-mist hover:text-ink min-w-[46px]"
              title="Fit plan to view"
            >
              {Math.round(view.scale * 100)}%
            </button>
            <button onClick={() => zoomBy(1.2)} className="px-2 py-1 text-mist hover:text-ink" title="Zoom in">
              +
            </button>
            <button onClick={() => fitToView()} className="px-2 py-1 text-mist hover:text-ink" title="Reset & fit">
              Fit
            </button>
          </div>

          <button
            onClick={() => setExpanded((v) => !v)}
            className="px-2 py-1 rounded-md border border-steel-2 bg-steel-0 text-mist hover:text-ink text-[12px]"
            title="Expand canvas height"
          >
            {expanded ? "Compact" : "Expand"}
          </button>

          <button
            onClick={() => setInspectorOpen((v) => !v)}
            className={`px-2 py-1 rounded-md border text-[12px] ${
              inspectorOpen
                ? "border-steel-3 bg-steel-1 text-ink"
                : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
            }`}
          >
            {inspectorOpen ? "Hide details" : "Details"}
          </button>
        </div>
      </div>

      {activePath && <div className="plan-warning">
        {traced ? `${traced.nodeIds.size} operators including #${selId} · Tracing ${trace}` :
          `${fmtHeatFull(by, critical.total)} across ${critical.nodeIds.size} operators · Sum of recorded ${HEAT_LABEL[by].toLowerCase()} values along one path.`}
        <button className="ml-3 underline" onClick={() => { setTrace(null); setCriticalOnly(false); }}>Clear highlight</button>
      </div>}
      {/* Top Bottlenecks quick-jump bar */}
      {bottlenecks.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5 text-[12px]">
          <span className="text-mist mr-0.5">Hottest:</span>
          {bottlenecks.slice(0, 4).map((n, i) => {
            const share = totalTimeMs > 0 ? Math.round((n.heat.timeMs / totalTimeMs) * 100) : 0;
            const active = selId === n.id;
            return (
              <button
                key={n.id}
                onClick={() => selectAndCenter(n.id)}
                className={`inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full border transition-colors ${
                  active
                    ? "border-ink bg-steel-2 text-ink font-medium"
                    : "border-steel-2 bg-steel-0 text-ink hover:border-steel-3"
                }`}
              >
                <span
                  className="w-2 h-2 rounded-full shrink-0"
                  style={{ background: heat(Math.max(0.25, Math.sqrt(n.heat[by] / maxHeat))) }}
                />
                <span className="text-mist num">#{i + 1}</span>
                <span className="truncate max-w-[140px]">{n.name}</span>
                <span className="num font-medium text-[var(--color-heat-3)]">
                  {by === "timeMs" && share > 0 ? `${share}%` : fmtHeatCompact(by, n.heat[by])}
                </span>
              </button>
            );
          })}
          {planStats.hasComet && (
            <span className="ml-auto inline-flex items-center gap-1 px-2 py-0.5 rounded-full bg-emerald-500/10 text-emerald-700 dark:text-emerald-300 border border-emerald-500/30 text-[11.5px] font-medium">
              Comet native: {planStats.nativeCount}/{planStats.opCount} ops (
              {Math.round((planStats.nativeCount / Math.max(1, planStats.opCount)) * 100)}%)
            </span>
          )}
        </div>
      )}

      {/* Main workspace: interactive DAG canvas + collapsible inspector */}
      <div className="flex flex-col lg:flex-row gap-4 items-stretch">
        <div
          ref={viewportRef}
          onMouseDown={handleMouseDown}
          onMouseMove={handleMouseMove}
          onMouseUp={handleMouseUp}
          onMouseLeave={handleMouseUp}
          className={`relative flex-1 min-w-0 overflow-hidden select-none rounded-lg border border-steel-2 bg-steel-1 ${
            expanded ? "h-[82vh]" : "h-[64vh] min-h-[460px]"
          } ${dragging ? "cursor-grabbing" : "cursor-grab"}`}
          style={{
            backgroundImage:
              "radial-gradient(circle, color-mix(in srgb, var(--color-faint) 24%, transparent) 1px, transparent 1px)",
            backgroundSize: "18px 18px",
          }}
        >
          {!placed ? (
            <div className="h-full flex items-center justify-center text-mist text-[13px]">
              Laying out {nonClusterNodes.length} operators…
            </div>
          ) : (
            <svg
              width="100%"
              height="100%"
              className="block"
              role="img"
              aria-label="Physical query execution plan"
            >
              <defs>
                <marker
                  id={arrowId}
                  viewBox="0 0 8 8"
                  refX="7"
                  refY="4"
                  markerWidth="6.5"
                  markerHeight="6.5"
                  orient="auto-start-reverse"
                >
                  <path d="M0,1 L7,4 L0,7 z" fill="var(--color-faint)" />
                </marker>
                <marker
                  id={arrowHotId}
                  viewBox="0 0 8 8"
                  refX="7"
                  refY="4"
                  markerWidth="7"
                  markerHeight="7"
                  orient="auto-start-reverse"
                >
                  <path d="M0,1 L7,4 L0,7 z" fill="var(--color-heat-2)" />
                </marker>
                <filter id={shadowId} x="-6%" y="-6%" width="112%" height="118%">
                  <feDropShadow dx="0" dy="1.5" stdDeviation="2" floodColor="#000000" floodOpacity="0.08" />
                </filter>
                <clipPath id={cardClipId}>
                  <rect width={NODE_W} height={NODE_H} rx={8} />
                </clipPath>
              </defs>

              <g transform={`translate(${view.tx},${view.ty}) scale(${view.scale})`}>
                {/* WholeStageCodegen Clusters */}
                {placed.clusters.map((c) => {
                  const childCount = clusterSizes.get(c.id) ?? 0;
                  return (
                    <g key={c.id} opacity={hasActiveDimming ? 0.65 : 1}>
                      <rect
                        x={c.x}
                        y={c.y}
                        width={c.w}
                        height={c.h}
                        rx={10}
                        fill="var(--color-steel-2)"
                        fillOpacity={0.32}
                        stroke="var(--color-steel-3)"
                        strokeWidth={1.2}
                        strokeDasharray="5 4"
                      />
                      <text
                        x={c.x + 12}
                        y={c.y + 19}
                        fill="var(--color-mist)"
                        fontSize={11.5}
                        fontWeight={600}
                      >
                        {c.node.name}
                        {c.node.heat.timeMs > 0 ? ` · ${compactMs(c.node.heat.timeMs)}` : ""}
                        {childCount > 0 ? ` · ${childCount} ops` : ""}
                      </text>
                    </g>
                  );
                })}

                {/* Edges with volume scaling & inline row/byte labels */}
                {placed.edges.map((e) => {
                  const fromNode = nodeById.get(e.from);
                  const isCrit = activePath?.edgeIndices.has(e.index);
                  const dimmed = hasActiveDimming && !(isCrit);
                  const flowRatio = fromNode
                    ? Math.log10(1 + Math.max(fromNode.heat.rows, fromNode.heat.shuffleBytes > 0 ? 100 : 0)) /
                      Math.max(1, Math.log10(1 + maxEdgeRows))
                    : 0;
                  const strokeW = isCrit ? 2.8 : 1.3 + flowRatio * 2.4;
                  const pathD = roundedOrthogonalPath(e.pts, 8);
                  const volLabel = view.scale >= 0.55 ? edgeVolumeLabel(fromNode) : null;
                  const anchor = volLabel ? edgeLabelAnchor(e.pts) : null;
                  const pillW = volLabel ? Math.max(46, volLabel.length * 6.2 + 12) : 0;

                  return (
                    <g key={e.index} opacity={dimmed ? 0.2 : 1}>
                      <path
                        d={pathD}
                        fill="none"
                        stroke={isCrit ? "var(--color-heat-2)" : "var(--color-faint)"}
                        strokeWidth={strokeW}
                        strokeOpacity={isCrit ? 0.95 : 0.65}
                        markerEnd={isCrit ? `url(#${arrowHotId})` : `url(#${arrowId})`}
                      />
                      {volLabel && anchor && (
                        <g transform={`translate(${anchor[0] - pillW / 2}, ${anchor[1] - 9})`}>
                          <rect
                            width={pillW}
                            height={18}
                            rx={9}
                            fill="var(--color-steel-0)"
                            stroke="var(--color-steel-3)"
                            strokeWidth={0.9}
                          />
                          <text
                            x={pillW / 2}
                            y={12.5}
                            textAnchor="middle"
                            fontSize={10}
                            fontFamily="var(--font-mono)"
                            fill="var(--color-mist)"
                          >
                            {volLabel}
                          </text>
                        </g>
                      )}
                    </g>
                  );
                })}

                {/* Rich Operator Cards */}
                {placed.nodes.map((p) => {
                  const info = enriched.get(p.id)!;
                  const v = p.node.heat[by];
                  const intensity = v > 0 ? Math.min(1, Math.sqrt(v / maxHeat)) : 0;
                  const hotColor = v > 0 ? heat(0.15 + 0.85 * intensity) : "var(--color-steel-3)";
                  const selected = selId === p.id;
                  const matched = searchMatchSet.has(p.id);
                  const highlighted = isNodeHighlighted(p.id);
                  const dimmed = hasActiveDimming && !highlighted && !selected;
                  const timePct = Math.round(info.timeShare * 100);

                  // Build compact status badges on row 4 (max 3 pills so they never clip)
                  const pills: { label: string; bg: string; fg: string }[] = [];
                  if (info.meta.isNative) {
                    pills.push({ label: "COMET", bg: "#05966922", fg: "#059669" });
                  } else if (info.meta.isTransition) {
                    pills.push({ label: info.meta.badge, bg: "#d9770626", fg: "#d97706" });
                  } else if (info.meta.badge) {
                    pills.push({ label: info.meta.badge, bg: `${info.meta.accent}1c`, fg: info.meta.accent });
                  }
                  if (p.node.heat.spillBytes > 0) {
                    pills.push({ label: "SPILL", bg: "#c8321e22", fg: "#c8321e" });
                  }
                  if (info.skew != null) {
                    pills.push({
                      label: `SPREAD ${info.skew.toFixed(1)}x`,
                      bg: "#ea580c22",
                      fg: "#ea580c",
                    });
                  }
                  if (p.node.stages.length > 0 && pills.length < 3) {
                    const st = p.node.stages.length === 1 ? `S${p.node.stages[0]}` : `${p.node.stages.length} stages`;
                    pills.push({ label: st, bg: "var(--color-tint-cool)", fg: "var(--color-cool)" });
                  }

                  const headerBadgeText =
                    by === "timeMs"
                      ? timePct >= 1
                        ? `${timePct}%`
                        : v > 0
                          ? compactMs(v)
                          : ""
                      : v > 0
                        ? fmtHeatCompact(by, v)
                        : "";
                  const headerBadgeW = headerBadgeText ? Math.max(36, headerBadgeText.length * 6.5 + 12) : 0;
                  const maxTitleChars = headerBadgeW > 0 ? 22 : 29;
                  const title =
                    p.node.name.length > maxTitleChars
                      ? p.node.name.slice(0, maxTitleChars - 1) + "…"
                      : p.node.name;

                  // Lay out bottom status pills left-to-right
                  let pillX = 12;
                  const placedPills = pills.slice(0, 3).map((pl) => {
                    const pw = Math.max(34, pl.label.length * 5.8 + 10);
                    const x = pillX;
                    pillX += pw + 5;
                    return { ...pl, x, w: pw };
                  });

                  const strokeColor = selected
                    ? "var(--color-ink)"
                    : matched
                      ? "var(--color-cool)"
                      : info.meta.isTransition
                        ? "#d97706"
                        : intensity > 0.55
                          ? hotColor
                          : "var(--color-steel-3)";

                  return (
                    <g
                      key={p.id}
                      transform={`translate(${p.x},${p.y})`}
                      opacity={dimmed ? 0.24 : 1}
                      className="cursor-pointer"
                      onClick={(e) => {
                        e.stopPropagation();
                        if (dragState.current.moved) return;
                        setSelId(p.id);
                        setInspectorOpen(true);
                      }}
                      tabIndex={0}
                      role="button"
                      aria-label={`${p.node.name} · ${measured(p.node, by) ? fmtHeatFull(by, v) : "No measurement"}`}
                      onKeyDown={(e) => {
                        if (e.key === "Enter" || e.key === " ") {
                          e.preventDefault();
                          setSelId(p.id);
                          setInspectorOpen(true);
                        }
                      }}
                    >
                      {/* Card body */}
                      <rect
                        width={p.w}
                        height={p.h}
                        rx={8}
                        fill="var(--color-steel-0)"
                        stroke={strokeColor}
                        strokeWidth={selected ? 2.2 : matched ? 2 : 1.1}
                        strokeDasharray={info.meta.isTransition && !selected ? "4 2.5" : undefined}
                        filter={`url(#${shadowId})`}
                      />

                      <g clipPath={`url(#${cardClipId})`}>
                      {/* Subtle warm heat wash on hot nodes */}
                      {intensity > 0.25 && (
                        <rect
                          x={4}
                          y={1}
                          width={p.w - 5}
                          height={p.h - 5}
                          rx={7}
                          fill={hotColor}
                          fillOpacity={0.05 + intensity * 0.08}
                          pointerEvents="none"
                        />
                      )}

                      {/* Left category accent bar */}
                      <path
                        d={`M 0 8 Q 0 0 8 0 L 5 0 L 5 ${p.h} L 8 ${p.h} Q 0 ${p.h} 0 ${p.h - 8} Z`}
                        fill={info.meta.accent}
                      />

                      {/* Row 1: Operator title */}
                      <text x={12} y={21} fontSize={12.5} fontWeight={600} fill="var(--color-ink)">
                        {title}
                      </text>

                      {/* Row 1 right: Heat / % share pill */}
                      {headerBadgeText && (
                        <g transform={`translate(${p.w - headerBadgeW - 8}, 8)`}>
                          <rect
                            width={headerBadgeW}
                            height={18}
                            rx={9}
                            fill={hotColor}
                            fillOpacity={intensity > 0.45 ? 0.92 : 0.22}
                          />
                          <text
                            x={headerBadgeW / 2}
                            y={12.5}
                            textAnchor="middle"
                            fontSize={10.5}
                            fontWeight={600}
                            fontFamily="var(--font-mono)"
                            fill={intensity > 0.45 ? "#ffffff" : "var(--color-ink)"}
                          >
                            {headerBadgeText}
                          </text>
                        </g>
                      )}

                      {/* Row 2: Context subtitle (table, join keys, partitioning, agg keys) */}
                      <text
                        x={12}
                        y={38}
                        fontSize={10.8}
                        fontFamily="var(--font-mono)"
                        fill="var(--color-mist)"
                      >
                        {info.subtitle || (p.node.cluster != null ? "WholeStageCodegen" : "—")}
                      </text>

                      {/* Row 3: Multi-metric inline strip */}
                      <text
                        x={12}
                        y={56}
                        fontSize={11}
                        fontWeight={500}
                        fontFamily="var(--font-mono)"
                        fill="var(--color-ink)"
                      >
                        {info.metricsStrip || "No recorded metrics"}
                      </text>

                      {/* Row 4: Status & category pills */}
                      {placedPills.map((pl) => (
                        <g key={pl.label} transform={`translate(${pl.x}, 64)`}>
                          <rect width={pl.w} height={16} rx={4} fill={pl.bg} />
                          <text
                            x={pl.w / 2}
                            y={11.5}
                            textAnchor="middle"
                            fontSize={9.5}
                            fontWeight={600}
                            fill={pl.fg}
                          >
                            {pl.label}
                          </text>
                        </g>
                      ))}

                      {/* Bottom heat bar */}
                      <rect
                        x={5}
                        y={p.h - 4}
                        width={p.w - 6}
                        height={3.5}
                        rx={1.5}
                        fill="var(--color-steel-2)"
                      />
                      {v > 0 && (
                        <rect
                          x={5}
                          y={p.h - 4}
                          width={Math.max(8, (p.w - 6) * intensity)}
                          height={3.5}
                          rx={1.5}
                          fill={hotColor}
                        />
                      )}
                      </g>
                    </g>
                  );
                })}
              </g>
            </svg>
          )}

          {/* Floating bottom-left hint */}
          <div className="pointer-events-none absolute bottom-2.5 left-3 hidden sm:flex items-center gap-2 text-[11px] text-mist bg-steel-0/85 backdrop-blur-xs px-2.5 py-1 rounded-md border border-steel-2">
            <span>Drag to pan</span>
            <span>·</span>
            <span>Scroll to zoom</span>
            <span>·</span>
            <span>Click operator to inspect</span>
          </div>

          {/* Floating interactive Minimap (bottom-right) */}
          {placed && placed.nodes.length > 4 && (
            <div className="absolute bottom-2.5 right-2.5 flex flex-col items-end gap-1">
              {showMinimap ? (
                <div className="rounded-md border border-steel-3 bg-steel-0/92 backdrop-blur-xs shadow-sm p-1.5">
                  <div className="flex items-center justify-between text-[10px] text-mist mb-1 px-0.5">
                    <span>Overview</span>
                    <button
                      type="button"
                      onClick={(e) => {
                        e.stopPropagation();
                        setShowMinimap(false);
                      }}
                      className="hover:text-ink"
                      title="Hide minimap"
                    >
                      ×
                    </button>
                  </div>
                  <svg
                    width={MINI_W}
                    height={MINI_H}
                    className="block cursor-pointer rounded bg-steel-1"
                    onClick={(e) => {
                      e.stopPropagation();
                      const rect = e.currentTarget.getBoundingClientRect();
                      const mx = (e.clientX - rect.left - 6) / miniScale;
                      const my = (e.clientY - rect.top - 6) / miniScale;
                      const vp = viewportRef.current;
                      if (!vp) return;
                      setView((prev) => ({
                        ...prev,
                        tx: vp.clientWidth / 2 - mx * prev.scale,
                        ty: vp.clientHeight / 2 - my * prev.scale,
                      }));
                    }}
                  >
                    <g transform={`translate(6,6) scale(${miniScale})`}>
                      {placed.nodes.map((n) => {
                        const v = n.node.heat[by];
                        const t = v > 0 ? 0.2 + 0.8 * Math.sqrt(v / maxHeat) : 0;
                        return (
                          <rect
                            key={n.id}
                            x={n.x}
                            y={n.y}
                            width={n.w}
                            height={n.h}
                            rx={12}
                            fill={selId === n.id ? "var(--color-cool)" : v > 0 ? heat(t) : "var(--color-faint)"}
                            fillOpacity={selId === n.id ? 1 : v > 0 ? 0.85 : 0.45}
                          />
                        );
                      })}
                      {/* Current viewport rectangle */}
                      {viewportRef.current && (
                        <rect
                          x={-view.tx / view.scale}
                          y={-view.ty / view.scale}
                          width={viewportRef.current.clientWidth / view.scale}
                          height={viewportRef.current.clientHeight / view.scale}
                          fill="var(--color-cool)"
                          fillOpacity={0.12}
                          stroke="var(--color-cool)"
                          strokeWidth={1.5 / miniScale}
                        />
                      )}
                    </g>
                  </svg>
                </div>
              ) : (
                <button
                  type="button"
                  onClick={(e) => {
                    e.stopPropagation();
                    setShowMinimap(true);
                  }}
                  className="px-2 py-1 rounded-md border border-steel-2 bg-steel-0/90 text-[11px] text-mist hover:text-ink"
                >
                  Map
                </button>
              )}
            </div>
          )}
        </div>

        {/* Collapsible Right Inspector / Plan Summary Drawer */}
        {inspectorOpen && (
          <aside
            className="w-full lg:w-[340px] shrink-0 rounded-lg border border-steel-2 bg-steel-0 p-4 overflow-y-auto max-h-[82vh]"
            aria-live="polite"
          >
            {selNode && selEnriched ? (
              <div className="space-y-4">
                {/* Header */}
                <div className="flex items-start justify-between gap-2">
                  <div className="min-w-0">
                    <div className="flex flex-wrap items-center gap-1.5 mb-1">
                      {selEnriched.meta.badge && (
                        <span
                          className="px-1.5 py-0.5 rounded text-[10.5px] font-semibold"
                          style={{
                            background: `${selEnriched.meta.accent}1f`,
                            color: selEnriched.meta.accent,
                          }}
                        >
                          {selEnriched.meta.badge}
                        </span>
                      )}
                      {selNode.heat.spillBytes > 0 && (
                        <span className="px-1.5 py-0.5 rounded text-[10.5px] font-semibold bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]">
                          SPILL
                        </span>
                      )}
                      {selEnriched.skew != null && (
                        <span className="px-1.5 py-0.5 rounded text-[10.5px] font-semibold bg-[var(--color-tint-heat)] text-[var(--color-heat-3)]">
                          SPREAD {selEnriched.skew.toFixed(1)}x
                        </span>
                      )}
                    </div>
                    <h3 className="font-semibold text-[15px] leading-snug break-words">#{selNode.id} · {selNode.name}</h3>
                    {selNode.table && (
                      <p className="text-[12px] code text-mist mt-0.5 truncate" title={selNode.table}>
                        {tableName(selNode.table)}
                      </p>
                    )}
                  </div>
                  <div className="flex items-center gap-1 shrink-0">
                    <button
                      onClick={() => centerOnNode(selNode.id, 1)}
                      className="px-2 py-1 rounded border border-steel-2 text-[11.5px] text-mist hover:text-ink"
                      title="Center operator in view"
                    >
                      Center
                    </button>
                    <button
                      onClick={() => { setSelId(null); setTrace(null); }}
                      className="px-2 py-1 rounded border border-steel-2 text-[11.5px] text-mist hover:text-ink"
                      title="Back to plan overview (Esc)"
                    >
                      ×
                    </button>
                  </div>
                </div>

                <div className="flex gap-2 flex-wrap">
                  {(["inputs", "outputs"] as const).map(dir => <button key={dir} className="control" aria-pressed={trace === dir}
                    disabled={!index[dir].get(selNode.id)?.length}
                    onClick={() => { setCriticalOnly(false); setSearch(""); setFilterMode("all"); setTrace(trace === dir ? null : dir); fitToView(); }}>
                    Trace {dir}
                  </button>)}
                </div>
                {findings.filter(f => f.id === selNode.id).map(f =>
                  <div className="plan-warning" key={f.title}><strong>{f.title}</strong><p>{f.detail}</p></div>)}
                {(["inputs", "outputs"] as const).map(dir => {
                  const ids = index[dir].get(selNode.id) ?? [];
                  return ids.length > 0 && <div key={dir} className="plan-neighbors">
                    <strong>{dir === "inputs" ? "Inputs" : "Consumers"}</strong>
                    {ids.map(i => {
                      const n = nodeById.get(dir === "inputs" ? graph.edges[i].from : graph.edges[i].to)!;
                      return <button key={i} onClick={() => selectAndCenter(n.id)}>
                        <span className="truncate">#{n.id} · {n.name}</span>
                        <span>{measured(n, "rows") ? compactCount(n.heat.rows) + " rows" : "View"} →</span>
                      </button>;
                    })}
                  </div>;
                })}
                {/* Stage links */}
                {selNode.stages.length > 0 && (
                  <div className="flex flex-wrap items-center gap-1.5 text-[12px]">
                    <span className="text-mist">Metric peaks</span>
                    {selNode.stages.map((s) => (
                      <button
                        key={s}
                        onClick={() => onStage(s)}
                        className="px-2 py-0.5 rounded bg-[var(--color-tint-cool)] text-cool hover:underline num font-medium"
                      >
                        Stage {s}
                      </button>
                    ))}
                  </div>
                )}

                {/* 2x2 KPI tiles */}
                <div className="grid grid-cols-2 gap-2">
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Recorded timing</div>
                    <div className="num text-[15px] font-semibold mt-0.5">
                      {measured(selNode, "timeMs") ? ms(selNode.heat.timeMs) : "–"}
                    </div>
                    {selEnriched.timeShare >= 0.01 && (
                      <div className="text-[11px] text-[var(--color-heat-3)] num font-medium">
                        {Math.round(selEnriched.timeShare * 100)}% of recorded timing
                      </div>
                    )}
                  </div>
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Rows out</div>
                    <div className="num text-[15px] font-semibold mt-0.5">
                      {measured(selNode, "rows") ? compactCount(selNode.heat.rows) : "–"}
                    </div>
                    {selNode.heat.rows > 0 && (
                      <div className="text-[11px] text-mist num">{count(selNode.heat.rows)}</div>
                    )}
                  </div>
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Shuffle write</div>
                    <div className="num text-[15px] font-semibold mt-0.5">
                      {measured(selNode, "shuffleBytes") ? bytes(selNode.heat.shuffleBytes) : "–"}
                    </div>
                  </div>
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Spill</div>
                    <div
                      className={`num text-[15px] font-semibold mt-0.5 ${
                        selNode.heat.spillBytes > 0 ? "text-fail" : ""
                      }`}
                    >
                      {measured(selNode, "spillBytes") ? bytes(selNode.heat.spillBytes) : "–"}
                    </div>
                  </div>
                </div>

                {/* Structured Metrics with min/med/max distribution */}
                <div>
                  <h4 className="text-[12px] font-semibold uppercase tracking-wide text-mist mb-2">
                    Metrics ({selNode.metrics.length})
                  </h4>
                  {selNode.metrics.length === 0 ? (
                    <p className="text-[12.5px] text-mist">No SQL metrics recorded for this operator.</p>
                  ) : (
                    <div className="divide-y divide-steel-2 border border-steel-2 rounded-md overflow-hidden">
                      {selNode.metrics.map((m, i) => {
                        const parsed = parseMetricDistribution(m.value);
                        const skewed = parsed.skewRatio != null && parsed.skewRatio >= 3;
                        return (
                          <div key={m.id ?? i} className="px-3 py-2 bg-steel-0 text-[12.5px]">
                            <div className="flex items-baseline justify-between gap-2">
                              <span className="text-mist truncate" title={m.name}>
                                {m.name}
                              </span>
                              <span className="num font-medium shrink-0">{parsed.headline}</span>
                            </div>
                            {parsed.min && parsed.med && parsed.max && (
                              <div className="mt-1 flex flex-wrap items-center justify-between gap-1 text-[11px] num text-mist">
                                <span>
                                  min {parsed.min} · med {parsed.med} ·{" "}
                                  <span className={skewed ? "text-[var(--color-heat-3)] font-medium" : ""}>
                                    max {parsed.max}
                                  </span>
                                </span>
                                {skewed && (
                                  <span className="px-1.5 py-0.2 rounded bg-[var(--color-tint-heat)] text-[var(--color-heat-3)] font-semibold">
                                    {parsed.skewRatio!.toFixed(1)}x max / median
                                  </span>
                                )}
                              </div>
                            )}
                            {parsed.maxLocation && (
                              <div className="text-[10.5px] text-faint num mt-0.5">{parsed.maxLocation}</div>
                            )}
                          </div>
                        );
                      })}
                    </div>
                  )}
                </div>

                {/* Operator Description */}
                {selNode.desc && (
                  <div>
                    <div className="flex items-center justify-between mb-1.5">
                      <h4 className="text-[12px] font-semibold uppercase tracking-wide text-mist">
                        Operator details
                      </h4>
                      <button
                        type="button"
                        onClick={() => {
                          navigator.clipboard?.writeText(selNode.desc);
                          setCopiedDesc(true);
                          setTimeout(() => setCopiedDesc(false), 1400);
                        }}
                        className="text-[11.5px] text-cool hover:underline"
                      >
                        {copiedDesc ? "Copied" : "Copy"}
                      </button>
                    </div>
                    <pre className="code text-[11.5px] leading-relaxed whitespace-pre-wrap break-all bg-steel-1 border border-steel-2 rounded-md p-2.5 text-mist max-h-56 overflow-auto">
                      {selNode.desc}
                    </pre>
                  </div>
                )}
              </div>
            ) : (
              /* Plan Overview when no node is selected */
              <div className="space-y-4">
                <div>
                  <h3 className="font-semibold text-[14.5px]">Plan overview</h3>
                  <p className="text-[12px] text-mist mt-0.5">
                    Select an operator to trace its inputs and inspect recorded metrics.
                  </p>
                </div>

                <div className="grid grid-cols-2 gap-2">
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Operators</div>
                    <div className="num text-[15px] font-semibold">{planStats.opCount}</div>
                    <div className="text-[11px] text-mist">
                      {planStats.clusterCount} codegen · {planStats.stageCount} stages
                    </div>
                  </div>
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Recorded timing</div>
                    <div className="num text-[15px] font-semibold">
                      {totalTimeMs > 0 ? ms(totalTimeMs) : "–"}
                    </div>
                    {planStats.skewCount > 0 && (
                      <div className="text-[11px] text-[var(--color-heat-3)]">
                        {planStats.skewCount} high-spread op{planStats.skewCount > 1 ? "s" : ""}
                      </div>
                    )}
                  </div>
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Shuffle writes</div>
                    <div className="num text-[15px] font-semibold">
                      {nonClusterNodes.some(n => measured(n, "shuffleBytes")) ? bytes(planStats.totalShuffle) : "–"}
                    </div>
                  </div>
                  <div className="rounded-md bg-steel-1 border border-steel-2 px-3 py-2">
                    <div className="text-[11px] text-mist">Total spill</div>
                    <div
                      className={`num text-[15px] font-semibold ${
                        planStats.totalSpill > 0 ? "text-fail" : ""
                      }`}
                    >
                      {nonClusterNodes.some(n => measured(n, "spillBytes")) ? bytes(planStats.totalSpill) : "–"}
                    </div>
                  </div>
                </div>

                {bottlenecks.length > 0 && (
                  <div>
                    <h4 className="text-[12px] font-semibold uppercase tracking-wide text-mist mb-2">
                      Top operators by {HEAT_LABEL[by].toLowerCase()}
                    </h4>
                    <ol className="space-y-1.5">
                      {bottlenecks.map((n) => {
                        const info = enriched.get(n.id)!;
                        const share = Math.round(info.timeShare * 100);
                        return (
                          <li key={n.id}>
                            <button
                              type="button"
                              onClick={() => selectAndCenter(n.id)}
                              className="w-full text-left px-2.5 py-2 rounded-md border border-steel-2 hover:border-steel-3 bg-steel-1/60 hover:bg-steel-1 transition-colors"
                            >
                              <div className="flex items-center justify-between gap-2 text-[12.5px]">
                                <span className="font-medium truncate">{n.name}</span>
                                <span className="num font-semibold text-[var(--color-heat-3)] shrink-0">
                                  {by === "timeMs" && share > 0 ? `${share}%` : fmtHeatCompact(by, n.heat[by])}
                                </span>
                              </div>
                              <div className="text-[11px] text-mist num truncate mt-0.5">
                                {info.metricsStrip || info.subtitle || "—"}
                              </div>
                            </button>
                          </li>
                        );
                      })}
                    </ol>
                  </div>
                )}

                {(graph.tablesRead.length > 0 || graph.tablesWritten.length > 0) && (
                  <div>
                    <h4 className="text-[12px] font-semibold uppercase tracking-wide text-mist mb-1.5">
                      Tables
                    </h4>
                    <ul className="space-y-1 text-[12px] code">
                      {graph.tablesRead.map((t) => (
                        <li key={`r-${t}`} className="truncate text-ink" title={t}>
                          <span className="text-mist mr-1.5">READ</span>
                          {tableName(t)}
                        </li>
                      ))}
                      {graph.tablesWritten.map((t) => (
                        <li key={`w-${t}`} className="truncate text-[var(--color-heat-4)]" title={t}>
                          <span className="text-mist mr-1.5">WRITE</span>
                          {tableName(t)}
                        </li>
                      ))}
                    </ul>
                  </div>
                )}
              </div>
            )}
          </aside>
        )}
      </div>
    </div>
  );
}
