import { comparisonPath, selectStatements } from "../comparison";
import { NativeSection } from "../components/NativeCoverage";
import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { appBase } from "../api";
import { bytes, count, ms, tableName, usd } from "../format";
import { eventPath, getRuns, getStatement, statementPath, type QueryDetail, type QueryRow } from "../queries";
import { navigate } from "../router";
import { CopyButton, Link } from "../components/ui";
import { SqlHighlight } from "../components/SqlHighlight";
import { ErrorBox, StateDot } from "./QueryHistory";

const PlanExplorer = lazy(() => import("../components/PlanExplorer").then((m) => ({ default: m.PlanExplorer })));

function parseRoute(path: string) {
  const [, , app, att, key] = path.split("/").map(decodeURIComponent);
  return { appId: app, attemptId: att === "_" ? null : att, key };
}

function buildMarkdownSummary(q: QueryDetail, ranked: { n: { name: string; heat: { timeMs: number; spillBytes: number; rows: number } }; share: number }[]): string {
  const lines = [
    `### Spark SQL Statement \`${q.statementId ?? q.key}\` (${q.state})`,
    `- **Engine**: \`${q.appId}\` · **User**: ${q.user ?? q.sparkUser} · **Submitted**: ${new Date(q.submitted).toISOString()}`,
    `- **Duration**: ${q.durationMs != null ? ms(q.durationMs) : "running"} · **Read**: ${bytes(q.inputBytes)} (${count(q.inputRecords)} rows) · **Shuffle**: ${bytes(q.shuffleReadBytes)} · **Spill**: ${q.spillBytes ? bytes(q.spillBytes) : "none"} · **Tasks**: ${count(q.tasks)}${q.failedTasks ? ` (${q.failedTasks} failed)` : ""}`,
  ];
  if (q.tablesRead.length || q.tablesWritten.length) {
    lines.push(
      `- **Tables**: ${[...q.tablesRead.map((t) => `read \`${tableName(t)}\``), ...q.tablesWritten.map((t) => `write \`${tableName(t)}\``)].join(", ")}`,
    );
  }
  if (ranked.length > 0) {
    lines.push(
      `- **Operator timer shares** ${ranked
        .slice(0, 3)
        .map(({ n, share }) => `${n.name} (${Math.round(share * 100)}%, ${ms(n.heat.timeMs)}${n.heat.spillBytes ? `, spill ${bytes(n.heat.spillBytes)}` : ""})`)
        .join(", ")}`,
    );
  }
  if (q.comet) {
    const { summary: s, reasons } = q.comet;
    lines.push(`- **Comet** · ${s.nativeOps} native / ${s.jvmOps} JVM / ${s.transitionOps} transitions`);
    for (const r of reasons.slice(0, 5)) lines.push(`  - ${r.category} · ${r.reason}`);
  }
  if (q.error) {
    lines.push(`- **Error**: \`${q.error.split("\n")[0].slice(0, 240)}\``);
  }
  lines.push("", "```sql", q.sql.length > 1500 ? `${q.sql.slice(0, 1500)}\n-- …truncated` : q.sql, "```");
  return lines.join("\n");
}

function downloadJson(filename: string, data: unknown) {
  const blob = new Blob([JSON.stringify(data, null, 2)], { type: "application/json;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

type Ranked = { n: { id: number; name: string; heat: { timeMs: number; spillBytes: number } }; share: number };

/** What the numbers say, in a sentence each, only when they say something. */
function Notes({ q, operators, onNode }: { q: QueryDetail; operators: Ranked[]; onNode: (id: number) => void }) {
  const notes: { key: string; tone: string; head: string; body: string; node?: number }[] = [];
  const first = operators[0];
  if (first && first.share >= 0.3) {
    notes.push({ key: "op", tone: "var(--color-heat-2)", head: `${first.n.name} holds ${Math.round(first.share * 100)}% of operator time`,
      body: `${ms(first.n.heat.timeMs)} summed over its tasks. Start with this operator.`, node: first.n.id });
  }
  if (q.spillBytes > 0) {
    const n = operators.filter((o) => o.n.heat.spillBytes > 0).sort((a, b) => b.n.heat.spillBytes - a.n.heat.spillBytes)[0];
    notes.push({ key: "spill", tone: "var(--color-fail)", head: `${bytes(q.spillBytes)} spilled to disk`,
      body: "Its partitions did not fit in execution memory. More shuffle partitions make each one smaller.", node: n?.n.id });
  }
  if (q.failedTasks > 0) {
    notes.push({ key: "tasks", tone: "var(--color-fail)", head: `${count(q.failedTasks)} of ${count(q.tasks)} tasks failed`,
      body: q.state === "FINISHED" ? "The query recovered by retrying them. Trace Spark events shows why they failed." : "Trace Spark events shows the first failure of each partition." });
  }
  if (q.durationMs != null && q.durationMs >= 5000 && q.tasks > 0 && q.runTimeMs < q.durationMs * 0.5) {
    notes.push({ key: "wait", tone: "var(--color-run)", head: "Mostly not running tasks",
      body: `Tasks ran for ${ms(q.runTimeMs)} in total over ${ms(q.durationMs)}. The rest is planning, driver work, or waiting for cores.` });
  }
  if (!notes.length) return null;
  return (
    <ul className="grid gap-3 sm:grid-cols-2 xl:grid-cols-3 mb-6" aria-label="What stands out">
      {notes.map((n) => (
        <li key={n.key} className="card px-4 py-3 text-[13px]" style={{ borderTop: `3px solid ${n.tone}` }}>
          <div className="font-semibold">{n.head}</div>
          <p className="text-mist mt-0.5">{n.body}</p>
          {n.node != null && <button className="text-cool font-medium hover:underline mt-1" onClick={() => onNode(n.node!)}>Show in plan</button>}
        </li>
      ))}
    </ul>
  );
}

export function QueryProfilePage({ path }: { path: string }) {
  const ref = parseRoute(path);
  const [q, setQ] = useState<QueryDetail | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [lookup, setLookup] = useState(false);
  const [lookupMessage, setLookupMessage] = useState("");
  const [similar, setSimilar] = useState<QueryRow[]>([]);
  const [execution, setExecution] = useState<number | undefined>(() => {
    const id = new URLSearchParams(location.search).get("execution");
    return id && /^\d+$/.test(id) && Number.isSafeInteger(+id) ? +id : undefined;
  });
  const [pending, setPending] = useState(false);
  const [focusNode, setFocusNode] = useState<{ id: number; seq: number } | null>(null);
  useEffect(() => {
    const c = new AbortController();
    setPending(true);
    setErr(null);
    getStatement(ref, true, c.signal, execution)
      .then(d => {
        if (c.signal.aborted) return;
        const url = new URL(location.href);
        if (execution != null) url.searchParams.set("execution", String(execution));
        else url.searchParams.delete("execution");
        history.replaceState(null, "", url);
        setFocusNode(null);
        setQ(d);
      })
      .catch((e) => { if (!c.signal.aborted) setErr(String(e?.message ?? e)); })
      .finally(() => { if (!c.signal.aborted) setPending(false); });
    return () => c.abort();
  }, [path, execution]);

  useEffect(() => {
    if (!lookup || !q) return;
    const c = new AbortController();
    setLookupMessage("Looking up matching SQL…");
    getRuns(q.fingerprint, q.submitted, 60, c.signal).then((rows) => {
      if (c.signal.aborted) return;
      setSimilar(rows);
      setLookupMessage(rows.some((r) => statementPath(r) !== statementPath(q)) ? "" : "No other matching runs found.");
    }).catch((e) => {
      if (!c.signal.aborted) { setLookupMessage(e.message); setLookup(false); }
    });
    return () => c.abort();
  }, [lookup, q]);

  const ranked = useMemo(() => {
    const ns = (q?.plan?.nodes ?? []).filter((n) => !n.isCluster && n.heat.timeMs > 0);
    const total = ns.reduce((s, n) => s + n.heat.timeMs, 0) || 1;
    return ns
      .map((n) => ({ n, share: n.heat.timeMs / total }))
      .sort((a, b) => b.share - a.share)
      .slice(0, 6);
  }, [q]);

  const markdownSummary = useMemo(() => (q ? buildMarkdownSummary(q, ranked) : ""), [q, ranked]);

  if (err && !q)
    return (
      <div className="px-8 py-10 max-w-xl">
        <h1 className="text-[16px] font-medium mb-1">This statement can't be shown</h1>
        <p className="text-mist">{err}</p>
        {execution != null && <button className="control mr-2" onClick={() => setExecution(undefined)}>Open default plan</button>}
        <Link to="/" className="text-cool hover:underline">
          Back to query history
        </Link>
      </div>
    );
  if (!q) return <div className="px-8 py-10 text-mist">Loading the statement…</div>;
  const sample = q.sample === true;
  const stats: { k: string; v: string; sub?: string; tone?: string }[] = [
    { k: "Duration", v: q.durationMs != null ? ms(q.durationMs) : "running", tone: q.state === "FAILED" ? "text-fail" : undefined },
    { k: "Data read", v: bytes(q.inputBytes), sub: `${count(q.inputRecords)} rows` },
    { k: "Shuffled", v: bytes(q.shuffleReadBytes) },
    { k: "Spilled to disk", v: q.spillBytes ? bytes(q.spillBytes) : "none", tone: q.spillBytes > 100 * 1024 * 1024 ? "text-warn" : undefined },
    { k: "Tasks", v: count(q.tasks), sub: q.failedTasks ? `${q.failedTasks} failed` : undefined, tone: q.failedTasks ? "text-fail" : undefined },
    { k: "CPU time", v: ms(q.cpuTimeMs) },
    { k: "Compute cost", v: q.costUsd > 0 ? usd(q.costUsd) : "–" },
  ];
  const simDur = similar.flatMap((s) => s.durationMs == null ? [] : [s.durationMs]).sort((a, b) => a - b);
  const medSim = simDur[Math.floor(simDur.length / 2)] ?? 1;
  const maxSim = Math.max(1, Math.min(simDur[simDur.length - 1] ?? 1, 3 * medSim), q.durationMs ?? 0);
  const shareUrl = typeof window !== "undefined" ? window.location.href : path;

  return (
    <div className="max-w-[1440px] mx-auto">
      <div className="text-[13px] text-mist mb-3 flex items-center gap-2">
        <Link to="/" className="hover:text-ink">
          Query history
        </Link>
        <span aria-hidden>/</span>
        <span className="truncate">Statement {q.statementId ?? q.key}</span>
        {sample && <span className="ml-2 px-1.5 py-0.5 rounded bg-[var(--color-tint-mark)] text-[var(--color-ink-mark)] text-[12px]">Sample data</span>}
      </div>

      <header className="flex flex-wrap items-start gap-x-8 gap-y-3 mb-5">
        <div className="min-w-0 flex-1">
          <div className="flex items-center gap-2 text-[13.5px] mb-1">
            <StateDot state={q.state} />
            <span className={`font-medium ${q.state === "FAILED" ? "text-fail" : ""}`}>{q.state === "FINISHED" ? "Succeeded" : q.state.charAt(0) + q.state.slice(1).toLowerCase()}</span>
            <span className="text-mist">
              run by <span className="text-ink">{q.user ?? q.sparkUser}</span> at {new Date(q.submitted).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "medium", hour12: false })}
            </span>
          </div>
          <div className="text-mist text-[13px]">
            on engine{" "}
            <Link to={`/history/${appBase(q.appId, q.attemptId)}/`} className="code text-[12.5px] text-cool hover:underline">
              {q.appId}
            </Link>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <button
            type="button"
            className="px-2.5 py-1.5 rounded-lg border border-steel-2 bg-steel-0 hover:border-cool text-[12px] font-medium"
            onClick={() => navigate(`/?from=${q.submitted - 12 * 3_600_000}&to=${q.submitted + 12 * 3_600_000}&fp=${encodeURIComponent(q.fingerprint)}`)}
          >
            24h runs
          </button>
          {!sample && (q.state === "FAILED" || q.failedTasks > 0) && <Link className="control" to={eventPath(q)}>Trace Spark events</Link>}
          <button className="control" onClick={() => { selectStatements([statementPath(q)]); navigate("/"); }}>Use as baseline</button>
          <CopyButton text={q.sql} label="Copy SQL" copiedLabel="Copied SQL" className="px-2.5 py-1.5 text-[12px]" />
          <CopyButton text={markdownSummary} label="Copy Markdown" copiedLabel="Copied summary" className="px-2.5 py-1.5 text-[12px]" />
          <CopyButton text={shareUrl} label="Copy link" copiedLabel="Link copied" className="px-2.5 py-1.5 text-[12px]" />
          {q.plan && (
            <button
              type="button"
              onClick={() => downloadJson(`plan-${q.appId}-${q.statementId ?? q.key}.json`, q.plan)}
              className="px-2.5 py-1.5 rounded-lg border border-steel-2 bg-steel-0 hover:border-cool text-[12px] font-medium"
              title="Download execution plan graph as JSON"
            >
              Plan JSON ↓
            </button>
          )}
        </div>
      </header>

      {q.error && <ErrorBox message={q.error} title="Why it failed" className="mb-5" />}

      <div className="grid grid-cols-1 lg:grid-cols-[minmax(0,1fr)_minmax(0,1fr)] gap-6 mb-6">
        <section aria-label="SQL">
          <pre className="text-[12.5px] leading-[1.6] bg-steel-0 border border-steel-2 rounded-xl p-4 whitespace-pre-wrap break-words h-full max-h-[260px] overflow-auto shadow-xs"><SqlHighlight sql={q.sql} /></pre>
        </section>
        <section aria-label="Totals" className="card grid grid-cols-2 sm:grid-cols-4 gap-px bg-steel-2 overflow-hidden self-start">
          {stats.map(({ k, v, sub, tone }) => (
            <div key={k} className="bg-steel-0 px-4 py-3">
              <div className="text-[11.5px] uppercase tracking-wider text-mist font-medium">{k}</div>
              <div className={`num text-[18px] font-semibold leading-tight mt-0.5 ${tone ?? ""}`}>{v}</div>
              {sub && <div className="text-[11.5px] text-mist num mt-0.5">{sub}</div>}
            </div>
          ))}
          <div className="bg-steel-0 px-4 py-3">
            <div className="text-[11.5px] uppercase tracking-wider text-mist font-medium">Tables</div>
            <ul className="text-[12px] code leading-[1.45] mt-1">
              {q.tablesRead.map((t) => (
                <li key={`r-${t}`} className="truncate" title={`${t} (read)`}>
                  <Link to={`/tables/${encodeURIComponent(t)}`} className="hover:text-cool hover:underline">
                    {tableName(t)}
                  </Link>
                </li>
              ))}
              {q.tablesWritten.map((t) => (
                <li key={`w-${t}`} className="truncate text-[var(--color-heat-4)]" title={`${t} (written)`}>
                  <Link to={`/tables/${encodeURIComponent(t)}`} className="hover:underline">
                    {tableName(t)}
                  </Link>
                </li>
              ))}
              {q.tablesRead.length + q.tablesWritten.length === 0 && <li className="text-mist">–</li>}
            </ul>
          </div>
        </section>
      </div>

      <Notes q={q} operators={ranked} onNode={(id) => {
        setFocusNode((prev) => ({ id, seq: (prev?.seq ?? 0) + 1 }));
        document.getElementById("execution-plan")?.scrollIntoView({ block: "start" });
      }} />

      <div className="space-y-6 mb-8">
        {ranked.length > 0 && (
          <section aria-label="Operator timing">
            <div className="flex flex-wrap items-baseline justify-between gap-2 mb-2.5">
              <div>
                <h2 className="text-[15px] font-semibold inline">Operator timing</h2>
                <span className="text-[12.5px] text-mist ml-2">Share of recorded operator timers · Select to locate in the plan</span>
              </div>
            </div>
            <ol className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2.5">
              {ranked.map(({ n, share }) => (
                <li key={n.id}>
                  <button
                    type="button"
                    onClick={() => {
                      setFocusNode(prev => ({ id: n.id, seq: (prev?.seq ?? 0) + 1 }));
                      document.getElementById("execution-plan")?.scrollIntoView({ block: "start" });
                    }}
                    className={`w-full text-left px-3 py-2.5 rounded-lg border transition-colors ${
                      focusNode?.id === n.id
                        ? "border-cool bg-[var(--color-tint-cool)]/40"
                        : "border-steel-2 bg-steel-0 hover:border-steel-3"
                    }`}
                  >
                    <div className="flex justify-between text-[13px] gap-2">
                      <span className="font-medium truncate">{n.name}</span>
                      <span className="num font-semibold">{Math.round(share * 100)}%</span>
                    </div>
                    <div className="h-1.5 rounded-full bg-steel-2 mt-1.5">
                      <div className="h-1.5 rounded-full" style={{ width: `${share * 100}%`, background: share > 0.25 ? "#c4421b" : share > 0.1 ? "#e3762d" : "#f2b35c" }} />
                    </div>
                    <div className="text-[12px] text-mist mt-1 num truncate">
                      {ms(n.heat.timeMs)}
                      {n.heat.spillBytes > 0 && ` · spilled ${bytes(n.heat.spillBytes)}`}
                      {n.heat.rows > 0 && ` · ${count(n.heat.rows)} rows`}
                    </div>
                  </button>
                </li>
              ))}
            </ol>
            {ranked[0]?.n.name === "SortMergeJoin" && (
              <div className="mt-3 text-[13px] border-l-2 border-[#e3762d] pl-3">
                <div className="font-medium">The largest recorded timer belongs to a sort-merge join</div>
                <p className="text-mist mt-0.5">
                  Check join keys for duplicates. If the join type permits broadcasting, compare the smaller side’s estimated bytes with
                  <span className="code text-[12px] break-all"> spark.sql.autoBroadcastJoinThreshold</span> and available executor memory.
                </p>
              </div>
            )}
          </section>
        )}
        <section id="execution-plan" aria-label="Query plan">
          <div className="flex items-center gap-3 flex-wrap mb-3">
            <h2 className="text-[17px] font-semibold">Execution plan</h2>
            {q.plan && <span className="text-xs text-mist">
              SQL {q.plan.executionId} · {q.plan.jobs.length} {q.plan.jobs.length === 1 ? "job" : "jobs"}
              {q.plan.completionTime != null && ` · ${ms(q.plan.completionTime - q.plan.submissionTime)}`}
            </span>}
            {pending && <span role="status">Loading execution…</span>}
            {q.planIds && q.planIds.length > 1 && <select className="control ml-auto" aria-label="SQL execution" disabled={pending}
              value={q.plan?.executionId} onChange={e => setExecution(Number(e.target.value))}>
              {q.planIds.map(id => <option key={id} value={id}>Execution {id}</option>)}
            </select>}
          </div>
          {err && <p role="alert">{err} <button className="underline" onClick={() => setExecution(undefined)}>Reload default</button></p>}
          {q.plan ? (
            <Suspense fallback={<div className="text-mist">Loading the plan…</div>}>
              <PlanExplorer key={q.plan.executionId} engine={sample ? null : appBase(q.appId, q.attemptId)}
                graph={q.plan}
                focusNode={focusNode}
                onStage={(s) => navigate(`/history/${appBase(q.appId, q.attemptId)}/stages/?stage=${s}`)}
              />
            </Suspense>
          ) : (
            <p className="text-mist max-w-prose">{q.planNote ?? "No plan was recorded for this statement."}</p>
          )}
        </section>
      </div>

      {q.comet?.detected && <NativeSection data={q.comet} focus={(operator) => {
        const node = q.plan?.nodes.filter((n) => n.name === operator && !n.isCluster).sort((a, b) => b.heat.timeMs - a.heat.timeMs)[0];
        if (node) {
          setFocusNode((prev) => ({ id: node.id, seq: (prev?.seq ?? 0) + 1 }));
          document.getElementById("execution-plan")?.scrollIntoView({ block: "start" });
        }
      }} />}
      {q.fingerprint && <section className="card p-4 mb-5 text-[13px]">
        <div className="flex flex-wrap items-center gap-3">
          <h2 className="font-semibold">Same normalized SQL</h2>
          {!lookup && <button className="control" onClick={() => setLookup(true)}>Find matching runs</button>}
          {lookupMessage && <span className="text-mist">{lookupMessage}</span>}
          {similar.some((r) => statementPath(r) !== statementPath(q)) &&
            <select className="control min-w-0 max-w-full" aria-label="Compare with another run" defaultValue="" onChange={(e) => {
              if (e.target.value) navigate(comparisonPath(e.target.value, statementPath(q)));
            }}>
              <option disabled value="">Choose a baseline…</option>
              {similar.filter((r) => statementPath(r) !== statementPath(q)).reverse().map((r) =>
                <option key={statementPath(r)} value={statementPath(r)}>{new Date(r.submitted).toLocaleString()} · {ms(r.durationMs)} · {r.appId} · {r.key}</option>)}
            </select>}
        </div>
      </section>}
      {similar.length > 1 && (
        <section aria-label="Matching runs of this query" className="card p-4">
          <h2 className="text-[15px] font-semibold mb-1">Matching runs of this query</h2>
          <p className="text-[12.5px] text-mist mb-3">Same normalized SQL, oldest on the left. This run is blue — click any bar to open that run.</p>
          <svg viewBox={`0 0 ${similar.length * 16} 90`} overflow="visible" className="w-full h-[90px]" preserveAspectRatio="none" role="img" aria-label="Durations of earlier runs">
            {similar.map((s, i) => {
              const h = Math.max(2, Math.min(1, (s.durationMs ?? 0) / maxSim) * 84);
              const me = statementPath(s) === statementPath(q);
              return (
                <rect
                  key={statementPath(s)}
                  x={i * 16 + 3}
                  y={88 - h}
                  width={10}
                  height={h}
                  rx={1.5}
                  className={me ? "" : "cursor-pointer hover:opacity-80 transition-opacity"}
                  fill={me ? "var(--color-cool)" : s.state === "FAILED" ? "var(--color-fail)" : "var(--color-faint)"}
                  onClick={() => {
                    if (!me) {
                      navigate(`/queries/${encodeURIComponent(s.appId)}/${encodeURIComponent(s.attemptId ?? "_")}/${encodeURIComponent(s.key)}`);
                    }
                  }}
                >
                  <title>{`${new Date(s.submitted).toLocaleString()}: ${ms(s.durationMs)}${(s.durationMs ?? 0) > maxSim ? " (clipped)" : ""}${me ? " (current)" : " — click to open"}`}</title>
                </rect>
              );
            })}
          </svg>
          <div className="text-[12px] text-mist mt-1.5 num">
            This run took <span className="text-ink font-medium">{ms(q.durationMs)}</span> · median of {simDur.length} timed runs is{" "}
            <span className="text-ink font-medium">{simDur.length ? ms(medSim) : "–"}</span>.
          </div>
        </section>
      )}
    </div>
  );
}
