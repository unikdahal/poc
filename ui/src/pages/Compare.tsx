import { useEffect, useState } from "react";
import { comparisonPath, parseStatement, selectStatements, useSelection } from "../comparison";
import { Icon } from "../components/Icon";
import { Coverage, NativeWork } from "../components/NativeCoverage";
import { CopyButton, Link, Loading } from "../components/ui";
import { bytes, count, ms } from "../format";
import { getStatement, statementPath, type QueryDetail } from "../queries";
import { navigate, withBase } from "../router";

function Statement({ q, label }: { q: QueryDetail; label: string }) {
  return <article className="card min-w-0 p-4">
    <div className="flex items-center justify-between gap-2">
      <h2 className="font-semibold">{label} · <span className={q.state === "FAILED" ? "text-fail" : q.state === "FINISHED" ? "text-ok" : ""}>{q.state}</span></h2>
      <Link className="inline-flex items-center gap-1 text-cool text-xs hover:underline" to={"/queries/" + statementPath(q)}>Profile &amp; DAG <Icon name="arrow" size={14} /></Link>
    </div>
    <div className="my-2 text-xs text-mist break-all">{q.appId} · {q.attemptId && "attempt " + q.attemptId + " · "}{q.key} · {new Date(q.submitted).toLocaleString()}</div>
    <pre className="code text-xs p-3 bg-steel-1 rounded-lg whitespace-pre-wrap break-all overflow-auto max-h-48">{q.sql}</pre>
    {q.error && <p className="text-fail text-xs mt-2 whitespace-pre-wrap break-words">{q.error.slice(0, 500)}</p>}
    <Coverage data={q.comet} />
    {q.planNote && <p className="mt-1 text-xs text-mist">{q.planNote}</p>}
  </article>;
}

type Value = number | null | undefined;
const percent = (v: number) => v.toFixed(1) + "%";
function Metrics({ a, b }: { a: QueryDetail; b: QueryDetail }) {
  const completed = a.state === "FINISHED" && b.state === "FINISHED";
  const x = a.comet?.summary;
  const y = b.comet?.summary;
  const rows: [string, Value, Value, (n: number) => string, ("points" | "lower" | "neutral")?][] = [
    ["Duration", a.durationMs, b.durationMs, ms, "lower"],
    ["Native operators", x?.totalOps ? x.nativeOpPct : null, y?.totalOps ? y.nativeOpPct : null, percent, "points"],
    ["Native time share", x?.nativeTimePct, y?.nativeTimePct, percent, "points"],
    ["JVM operators", x?.jvmOps, y?.jvmOps, count, "lower"],
    ["Transitions", x?.transitionOps, y?.transitionOps, count, "lower"],
    ["Native operator time", x?.nativeTimeMs || null, y?.nativeTimeMs || null, ms],
    ["JVM operator time", x?.jvmTimeMs || null, y?.jvmTimeMs || null, ms],
    ["Transition time", x?.transitionTimeMs || null, y?.transitionTimeMs || null, ms],
    ["CPU time", a.cpuTimeMs, b.cpuTimeMs, ms, "lower"],
    ["Input", a.inputBytes, b.inputBytes, bytes],
    ["Input rows", a.inputRecords, b.inputRecords, count],
    ["Shuffle read", a.shuffleReadBytes, b.shuffleReadBytes, bytes, "lower"],
    ["Shuffle write", a.shuffleWriteBytes, b.shuffleWriteBytes, bytes, "lower"],
    ["Spill", a.spillBytes, b.spillBytes, bytes, "lower"],
    ["Failed tasks", a.failedTasks, b.failedTasks, count, "lower"],
  ];
  return <section className="card overflow-auto">
    <table className="grid-table w-full num text-[13px]">
      <thead><tr><th>Metric</th><th className="r">Baseline</th><th className="r">Candidate</th><th className="r">Change</th></tr></thead>
      <tbody>{rows.map(([name, l, r, fmt, kind]) => {
        if (l == null && r == null) return null;
        const d = l == null || r == null ? null : r - l;
        const good = d && kind && (kind === "points" ? d > 0 : d < 0);
        const delta = d == null ? "–" : !d ? "=" : (d > 0 ? "+" : "") +
          (kind === "points" ? d.toFixed(1) + " pp" : fmt(d)) +
          (kind !== "points" && l ? " (" + percent(100 * d / l) + ")" : "");
        return <tr key={name}><td>{name}</td><td className="r">{l == null ? "–" : fmt(l)}</td><td className="r">{r == null ? "–" : fmt(r)}</td>
          <td className={`r ${!completed || !kind || !d ? "text-mist" : good ? "text-[var(--color-ink-ok)]" : "text-[var(--color-ink-mark)]"}`}>{delta}</td></tr>;
      })}</tbody>
    </table>
  </section>;
}

export function ComparePage({ search }: { search: string }) {
  const chosen = useSelection();
  const params = new URLSearchParams(search);
  const base = params.get("base") ?? chosen[0];
  const target = params.get("target") ?? chosen[1];
  const [pair, setPair] = useState<Map<string, QueryDetail>>(new Map());
  const [error, setError] = useState("");
  // An order-independent key keeps swaps entirely local, including Back.
  const key = base && target && base !== target ? JSON.stringify([base, target].sort()) : "";
  useEffect(() => {
    if (!key) return;
    const ids: string[] = JSON.parse(key);
    const controller = new AbortController();
    const load = async () => {
      const results = new Map<string, QueryDetail>();
      for (const id of ids) {
        const ref = parseStatement(id);
        if (!ref) throw new Error("Invalid statement link");
        results.set(id, await getStatement(ref, "summary", controller.signal));
        if (controller.signal.aborted) return;
      }
      setPair(results);
    };
    setError("");
    load().catch((e) => { if (!controller.signal.aborted) setError(e.message); });
    return () => controller.abort();
  }, [key]);
  const a = pair.get(base);
  const b = pair.get(target);
  const ready = key && a && b;
  return <div className="max-w-[1200px] mx-auto space-y-5 pb-8">
    <header className="flex flex-wrap items-center justify-between gap-3">
      <div><h1 className="text-[25px] font-semibold tracking-tight">SQL compare</h1>
        <p className="text-mist mt-1 text-[13px]">{ready ? a.sql === b.sql ? "Identical SQL text" : a.fingerprint && a.fingerprint === b.fingerprint ? "Same normalized SQL · text differs" : "Different SQL templates · check that the workloads are comparable" : "Compare two statements across Spark applications."}</p>
      </div>
      <div className="flex flex-wrap gap-2">
        {ready && <>
          <button className="control" onClick={() => navigate(comparisonPath(target, base))}>⇄ Swap</button>
          <CopyButton text={new URL(withBase(comparisonPath(base, target)), location.origin).href} label="Copy link" copiedLabel="Copied" />
        </>}
        <button className="control" onClick={() => { if (key) selectStatements([]); navigate("/"); }}>{key ? "New comparison" : "Choose statements →"}</button>
      </div>
    </header>
    {error ? <p role="alert" className="card p-5 text-fail">{error}</p> : !key ?
      <div className="card p-8 text-[14px]"><h2 className="font-semibold mb-2">{base ? "Choose one more statement" : "Start in query history"}</h2>
        <p className="text-mist mb-4">Check two rows, even across different searches. The first is your baseline. You can also compare matching runs from a query profile.</p>
        <Link className="text-cool hover:underline" to="/">Open query history →</Link></div>
      : !ready ? <Loading what="both statements" /> : <>
        <div className="grid gap-4 md:grid-cols-2"><Statement q={a} label="Baseline" /><Statement q={b} label="Candidate" /></div>
        <Metrics a={a} b={b} />
        <p className="text-xs text-mist">Comet coverage uses the longest execution in each statement. Transitions count separately. Recorded operator timers can overlap and omit untimed work. Changes in shares use percentage points (pp).</p>
        {b.comet && <section className="card p-5">
          <h2 className="text-[16px] font-semibold">Candidate · DataFusion Comet</h2>
          <NativeWork data={b.comet} baseline={a.comet} />
        </section>}
      </>}
  </div>;
}
