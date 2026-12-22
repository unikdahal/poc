import { Fragment, lazy, Suspense, useEffect, useMemo, useRef, useState } from "react";
import type { PlanGraph, PlanNode } from "../api";
import { call } from "../queries";
import { bytes, count, ms } from "../format";
import { CopyButton, ErrorNote } from "./ui";
import { fmtHeatFull, nodeSkew, nodeSkewRatio, type HeatBy } from "./planMeta";
import { indexPlan, measured, rowChange, type PlanIndex } from "./planAnalysis";
import "./plan.css";

const Graph = lazy(() => import("./QueryGraph").then(m => ({ default: m.QueryGraph })));
const columns = { timeMs: "Timing", rows: "Rows out", shuffleBytes: "Shuffle write", spillBytes: "Spill" };
const metrics = Object.keys(columns) as HeatBy[];
const PAGE = 40;

function Operators({ index, focus, open }: { index: PlanIndex; focus: { id: number; seq: number } | null; open?: (id: number) => void }) {
  const [term, setTerm] = useState("");
  const [sort, setSort] = useState<HeatBy>("timeMs");
  const [page, setPage] = useState(0);
  const [selected, setSelected] = useState(focus?.id);
  const handled = useRef<typeof focus>(null);
  const rows = useMemo(() => {
    const q = term.trim().toLowerCase();
    const score = (n: PlanNode) => measured(n, sort) ? n.heat[sort] : -1;
    return [...index.nodes.values()].filter(n => !q || [n.name, n.table, n.id, ...n.stages, n.desc]
      .some(v => String(v ?? "").toLowerCase().includes(q))).sort((a, b) => score(b) - score(a) || a.id - b.id);
  }, [term, sort, index]);
  useEffect(() => {
    if (!focus || handled.current === focus) return;
    // A finding can point outside the current filter or page. Respect
    // subsequent edits to the search and sorting controls.
    const at = rows.findIndex(n => n.id === focus.id);
    if (at < 0 && term) {
      setTerm("");
      return;
    }
    handled.current = focus;
    setSelected(focus.id);
    setPage(Math.max(0, Math.floor(at / PAGE)));
  }, [focus, term, rows]);
  return <section className="card plan-table">
    <div className="plan-line">
      <input type="search" className="control" aria-label="Filter operators" placeholder="Find an operator or stage" value={term}
        onChange={e => { setTerm(e.target.value); setPage(0); }} />
      <span>{count(rows.length)} operators · A dash means no measurement</span>
      <select className="control ml-auto" aria-label="Rank operators" value={sort} onChange={e => { setSort(e.target.value as HeatBy); setPage(0); }}>
        {metrics.map(k => <option key={k} value={k}>{columns[k]} · highest first</option>)}
      </select>
    </div>
    <div className="overflow-auto">
      <table><thead><tr><th>Operator</th>{metrics.map(k => <th key={k}>{columns[k]}</th>)}<th>Spread ≥ 3×</th><th /></tr></thead>
      <tbody>{rows.slice(page * PAGE, (page + 1) * PAGE).map(n => {
        const skew = nodeSkewRatio(n);
        const change = rowChange(index, n);
        return <Fragment key={n.id}>
          <tr><td><button aria-expanded={selected === n.id} onClick={() => setSelected(selected === n.id ? undefined : n.id)}>#{n.id} · {n.name}</button></td>
            {metrics.map(k => <td key={k} className={k === "spillBytes" && n.heat[k] > 0 ? "text-fail" : ""}>
              {measured(n, k) ? k === "rows" ? count(n.heat.rows) : fmtHeatFull(k, n.heat[k]) : "–"}
            </td>)}
            <td>{skew ? skew.toFixed(1) + "×" : "–"}</td>
            <td>{open && <button onClick={() => open(n.id)}>Locate →</button>}</td>
          </tr>
          {selected === n.id && <tr><td colSpan={7}><div className="op-detail">
            <div><strong>Inputs</strong> {index.inputs.get(n.id)?.map(i => "#" + index.edges[i].from).join(", ") || "–"} · <strong>Consumers</strong> {index.outputs.get(n.id)?.map(i => "#" + index.edges[i].to).join(", ") || "–"}</div>
            {change && <div>Output is {change.ratio.toFixed(2)}× the {change.join ? "larger " : ""}input of {count(change.base)} rows.</div>}
            <p className="code">{n.desc}</p>
            {n.metrics.map((m, i) => <div key={i}><strong>{m.name}</strong> · {m.value ?? "No reading"}</div>)}
          </div></td></tr>}
        </Fragment>;
      })}</tbody></table>
    </div>
    {rows.length > PAGE && <div className="plan-line">
      <button className="control" disabled={!page} onClick={() => setPage(page - 1)}>Previous</button>
      {page + 1} / {Math.ceil(rows.length / PAGE)}
      <button className="control" disabled={(page + 1) * PAGE >= rows.length} onClick={() => setPage(page + 1)}>Next</button>
    </div>}
  </section>;
}

interface Stage {
  stage: number; attempt: number; status: string; durationMs: number | null; complete: number; failed: number;
  retained: number; sample: number; median: number | null; p95: number | null; spill: number; shuffle: number;
  gc: number; run: number; slowest: { task: number; executor: string; partition: number; durationMs: number } | null;
}
type Report = { stages: Stage[]; total: number; missing: number };

function StageEvidence({ url, onStage }: { url: string; onStage: (s: string) => void }) {
  const [report, setReport] = useState<Report>();
  const [error, setError] = useState("");
  useEffect(() => {
    const c = new AbortController();
    call<Report>(url, c.signal).then(d => { if (!c.signal.aborted) setReport(d); })
      .catch(e => { if (!c.signal.aborted) setError(e.message); });
    return () => c.abort();
  }, [url]);
  if (error) return <ErrorNote error={error} />;
  if (!report) return <p role="status">Reading retained stage metrics…</p>;
  return <section className="card plan-table">
    <div className="plan-line"><strong>Stage attempts by duration</strong>
      <span>Task times use retained successes. Stage totals include retries.</span>
    </div>
    {(report.missing > 0 || report.total > report.stages.length) && <p className="plan-warning">
      Showing {report.stages.length} of {report.total} attempts. {report.missing} stage IDs have no retained attempt.
    </p>}
    {report.stages.length ? <div className="overflow-auto">
      <table><thead><tr><th>Stage</th><th>Duration</th><th>Tasks retained</th><th>Failed</th><th>Median</th><th>p95</th><th>Slowest task</th><th>GC / run</th><th>Shuffle read</th><th>Disk spill</th></tr></thead>
      <tbody>{report.stages.map(s => {
        const key = s.stage + "." + s.attempt;
        const t = s.slowest;
        const ratio = t && s.median && s.retained >= 3 ? t.durationMs / s.median : 0;
        return <tr key={key}><td><button onClick={() => onStage(key)}>Stage {key} →</button><small>{s.status}</small></td>
          <td>{ms(s.durationMs)}
            {s.durationMs != null && <div className="stage-bar"><i style={{ width: 100 * s.durationMs / Math.max(report.stages[0].durationMs ?? 0, 1) + "%" }} /></div>}
          </td><td>{count(s.retained)} / {count(s.complete)}
            {s.sample < s.retained && <small>{count(s.sample)} sampled</small>}</td>
          <td className={s.failed ? "text-fail" : ""}>{s.failed}</td><td>{ms(s.median)}</td><td>{ms(s.p95)}</td>
          <td>{t ? <>{ms(t.durationMs)} {ratio >= 3 && <b className="text-fail">{ratio.toFixed(1)}× median</b>}
            <small>Task {t.task} · Partition {t.partition} · Executor {t.executor}</small></> : "–"}</td>
          <td>{s.run > 0 ? (s.gc * 100 / s.run).toFixed(1) + "%" : "–"}</td>
          <td>{bytes(s.shuffle)}</td><td className={s.spill ? "text-fail" : ""}>{bytes(s.spill)}</td></tr>;
      })}</tbody></table>
      <p className="plan-line">Check the slowest partition for uneven data, spill and GC. Max / median describes the spread of retained task times.</p>
    </div> : <p className="plan-line">No stage attempts were retained for this execution.</p>}
  </section>;
}

function findings(index: PlanIndex) {
  type Finding = { id: number; title: string; value: string; detail: string; score: number };
  const best = new Map<string, Finding>();
  const record = (f: Finding) => { if (f.score > (best.get(f.title)?.score ?? 0)) best.set(f.title, f); };
  let timed = 0;
  for (const n of index.nodes.values()) {
    const id = n.id;
    if (measured(n, "timeMs")) timed++;
    const skew = nodeSkew(n);
    const change = rowChange(index, n);
    if (n.heat.spillBytes > 0) record({ id, title: "Largest spill", value: bytes(n.heat.spillBytes), score: n.heat.spillBytes,
      detail: "Check partition sizes and concurrent tasks before raising executor memory." });
    if (change && change.join && change.ratio >= 2) record({ id, title: "Join expansion", value: change.ratio.toFixed(1) + "×", score: change.ratio,
      detail: `Output grew from ${count(change.base)} rows on the larger input to ${count(n.heat.rows)}. Check key uniqueness on both sides.` });
    if (skew) record({ id, title: "Metric spread", value: "~" + skew.ratio.toFixed(1) + "×", score: skew.ratio,
      detail: `Peak ${skew.name} was ${skew.max} at ${skew.location}, compared with a median of ${skew.median}. Check task durations in Stage attempts.` });
    if (n.heat.shuffleBytes > 0) record({ id, title: "Largest shuffle write", value: bytes(n.heat.shuffleBytes), score: n.heat.shuffleBytes,
      detail: "Check whether filters or partial aggregation can run before the exchange." });
  }
  return { timed, items: [...best.values()] };
}

export function PlanExplorer({ graph, engine, focusNode, onStage }: {
  graph: PlanGraph; engine: string | null; focusNode: {id: number; seq: number} | null; onStage: (s: string) => void;
}) {
  const index = useMemo(() => indexPlan(graph), [graph]);
  const analysis = useMemo(() => findings(index), [index]);
  const large = graph.nodes.length > 250 || graph.edges.length > 500;
  const graphical = index.valid && index.nodes.size > 0;
  const [tab, setTab] = useState(large || !graphical ? "Operators" : "Graph");
  const [layoutError, setLayoutError] = useState(false);
  const [focus, setFocus] = useState(focusNode);
  const open = (id: number) => {
    setFocus(old => ({ id, seq: (old?.seq ?? 0) + 1 }));
    setTab(graphical && !large ? "Graph" : "Operators");
  };
  useEffect(() => { if (focusNode) open(focusNode.id); }, [focusNode]);
  const summary = [`SQL execution ${graph.executionId} · ${index.nodes.size} operators · ${analysis.timed} timed`,
    ...analysis.items.map(f => `${f.title} · ${f.value} · #${f.id} ${index.nodes.get(f.id)?.name}\n${f.detail}`)].join("\n");
  return <div className="plan-explorer">
    <div className="plan-tabs">
      {["Graph", "Operators", ...(engine ? ["Stage attempts"] : [])].map(t =>
        <button key={t} disabled={t === "Graph" && !graphical} aria-pressed={t === tab} onClick={() => setTab(t)}>{t}</button>)}
      <div className="ml-auto"><CopyButton label="Copy findings" text={summary} /></div>
    </div>
    {layoutError && tab === "Operators" && <p className="plan-warning">Graph layout failed. Inspect the operator list or retry Graph.</p>}
    {!index.valid && <p className="plan-warning">The plan has missing links or a cycle. Only individual operator metrics are available.</p>}
    {large && tab === "Operators" && <p className="plan-warning">Large plan opened as a paged list to conserve memory. Select Graph to load the layout.</p>}
    {tab === "Stage attempts" ? <StageEvidence url={`/v2/apps/${engine}/sql/${graph.executionId}/stages`} onStage={onStage} /> : <>
      {analysis.items.length > 0 && <div className="plan-findings">{analysis.items.map(f =>
        <button className="card" key={f.title} onClick={() => open(f.id)} title={f.detail}>
          <span>{f.title}</span><b>{f.value}</b><small>#{f.id} · {index.nodes.get(f.id)?.name} →</small>
        </button>)}</div>}
      <p className="text-xs text-mist">{analysis.timed} of {index.nodes.size} operators have timing metrics. Timers can overlap across tasks and operators.</p>
      {tab === "Operators" ? <Operators index={index} focus={focus} open={graphical && !large ? open : undefined} /> :
        <Suspense fallback={<p>Preparing the graph…</p>}><Graph graph={graph} index={index} focusNode={focus} onStage={onStage} findings={analysis.items} onLayoutError={() => { setLayoutError(true); setTab("Operators"); }} /></Suspense>}
    </>}
  </div>;
}
