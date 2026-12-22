import type { NativeProfile } from "../queries";
import { count, ms } from "../format";

export function Coverage({ data }: { data?: NativeProfile }) {
  const s = data?.summary;
  if (!data || !s?.totalOps) return <p className="text-mist mt-3">No operator coverage recorded</p>;
  return <div className="mt-4">
    <div className="flex justify-between items-baseline gap-2">
      <strong className="text-[24px] tracking-tight num">{s.nativeOpPct.toFixed(1)}% <span className="text-[13px] font-medium">native</span></strong>
      <span className="text-xs text-mist">Execution #{data.executionId}</span>
    </div>
    <div className="coverage-track"><span style={{ width: s.nativeOpPct + "%" }} /></div>
    <div className="flex flex-wrap gap-x-4 gap-y-1 num text-xs">
      <span className="text-[var(--color-ink-ok)]">{count(s.nativeOps)} native</span>
      <span>{count(s.jvmOps)} JVM</span>
      <span>{count(s.transitionOps)} transitions</span>
    </div>
    {!data.detected && <p className="mt-2 text-xs text-mist">No Comet markers found for this execution.</p>}
  </div>;
}

export function NativeWork({ data, baseline, focus }: {
  data: NativeProfile;
  baseline?: NativeProfile;
  focus?: (operator: string) => void;
}) {
  const ops = data.jvmOperators.filter((op) => op.count);
  const previous = new Map(baseline?.jvmOperators.map((op) => [op.operator, op.count]));
  const reasons = new Set(data.reasons.map((r) => r.reason));
  const before = new Set(baseline?.reasons.map((r) => r.reason));
  const gone = baseline?.reasons.filter((r) => !reasons.has(r.reason)) ?? [];
  return <div className="grid gap-5 lg:grid-cols-2 mt-5 text-[13px]">
    <section className="min-w-0">
      <h3 className="font-semibold text-[14px]">JVM operators to investigate</h3>
      <p className="text-mist my-2 text-xs">Ranked by recorded time, then count. JVM placement alone doesn’t prove a fallback.</p>
      {ops.length ? <div className="max-h-72 overflow-auto">
        <table className="grid-table w-full">
          <thead><tr><th>Operator</th>{baseline && <th className="r">Base</th>}<th className="r">Count</th><th className="r">Time</th></tr></thead>
          <tbody>{ops.map((op) => <tr key={op.operator}>
            <td className="max-w-56 truncate" title={op.operator}>{focus ?
              <button className="text-cool hover:underline" onClick={() => focus(op.operator)}>{op.operator} →</button> : op.operator}</td>
            {baseline && <td className="r num">{previous.get(op.operator) ?? 0}</td>}
            <td className="r num">{op.count}</td><td className="r num">{op.timeMs > 0 ? ms(op.timeMs) : "–"}</td>
          </tr>)}</tbody>
        </table>
      </div> : <p>No JVM operators in this plan.</p>}
    </section>
    <section className="min-w-0">
      <h3 className="font-semibold text-[14px]">Comet fallback evidence</h3>
      <div className="max-h-72 overflow-auto mt-2">
        {!data.reasons.length && <p className="text-mist">No explicit reasons recorded.
          {ops.length > 0 && !data.explainFallbackEnabled && <> Capture explanations on the next run with <code className="break-all">spark.comet.explainFallback.enabled=true</code>.</>}
        </p>}
        {data.reasons.map((r) => <div className="fallback-item" key={r.reason}>
          <div className="text-[var(--color-ink-mark)] font-medium">{baseline && (before.has(r.reason) ? "Repeated · " : "New · ")}{r.category}</div>
          <div className="code mt-1">{r.operators.join(", ")}{r.operators.length > 0 && " · "}{r.reason}</div>
          {r.hint && <p className="mt-1 text-mist">{r.hint}</p>}
        </div>)}
        {gone.map((r) => <div className="fallback-item" key={r.reason}>
          <div className="text-[var(--color-ink-ok)] font-medium">Only in baseline · {r.category}</div>
          <div className="code mt-1">{r.reason}</div>
        </div>)}
      </div>
    </section>
  </div>;
}

export function NativeSection({ data, focus }: { data: NativeProfile; focus: (operator: string) => void }) {
  const s = data.summary;
  return <section className="card mb-6 p-5">
    <h2 className="font-semibold text-[16px]">DataFusion Comet</h2>
    <div className="grid md:grid-cols-2 gap-5 items-end">
      <Coverage data={data} />
      <div className="text-[13px]">
        <div className="font-medium num">{s.nativeTimePct == null ? "Operator timing unavailable" : s.nativeTimePct.toFixed(1) + "% of recorded operator time in native code"}</div>
        <p className="text-xs text-mist mt-1">Selected execution only. Operator timers can overlap. Transitions are excluded from operator coverage.</p>
      </div>
    </div>
    <NativeWork data={data} focus={focus} />
  </section>;
}
