import { useState } from "react";
import { api } from "../api";
import { bytes, ms, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate } from "../router";
import { Empty, ErrorNote, Loading } from "../components/ui";

const METRIC_FMT: Record<string, (v: number) => string> = {
  duration_ms: ms,
  cost_usd: usd,
  input_bytes: bytes,
  shuffle_read_bytes: bytes,
  shuffle_write_bytes: bytes,
  spill_bytes: bytes,
  failed_tasks: (v) => v.toLocaleString(),
  tasks: (v) => v.toLocaleString(),
};
const METRIC_NAME: Record<string, string> = {
  duration_ms: "Duration",
  cost_usd: "Estimated cost",
  input_bytes: "Input read",
  shuffle_read_bytes: "Shuffle read",
  shuffle_write_bytes: "Shuffle write",
  spill_bytes: "Disk spill",
  failed_tasks: "Failed tasks",
  tasks: "Tasks",
};

export function ComparePage({ search }: { search: string }) {
  const p = new URLSearchParams(search);
  const base = p.get("base") ?? "";
  const target = p.get("target") ?? "";
  const runs = useLoad(() => api.runs(), []);
  const [b, setB] = useState(base);
  const [t, setT] = useState(target);
  const diff = useLoad(() => (base && target ? api.diff(base, target) : Promise.resolve(null)), [base, target]);
  const options = (runs.data ?? []).map((r) => ({
    v: r.attemptId ? `${r.id}/${r.attemptId}` : r.id,
    label: `${r.name} (${r.id} · ${when(r.startTime)})`,
  }));

  const swap = () => {
    setB(t);
    setT(b);
    if (b && t) navigate(`/compare?base=${encodeURIComponent(t)}&target=${encodeURIComponent(b)}`);
  };

  return (
    <div className="max-w-[1240px] mx-auto pb-12">
      <header className="mb-5">
        <h1 className="text-[26px] font-semibold tracking-tight leading-tight">Compare Engines</h1>
        <p className="text-mist text-[13px] mt-0.5 max-w-[76ch]">
          Diff two Spark engines or runs side-by-side: configuration changes, total resource deltas, join strategy shifts, and regressed stages.
        </p>
      </header>

      <form
        className="card p-4 flex flex-wrap gap-3 items-end mb-6"
        onSubmit={(e) => {
          e.preventDefault();
          navigate(`/compare?base=${encodeURIComponent(b)}&target=${encodeURIComponent(t)}`);
        }}
      >
        <label className="flex-1 min-w-[260px] flex flex-col gap-1">
          <span className="text-mist text-[11.5px] font-semibold uppercase tracking-wide">Baseline (Before)</span>
          <select value={b} onChange={(e) => setB(e.target.value)} className="w-full h-9 bg-steel-1 border border-steel-3 rounded-lg px-2.5 text-[13px]">
            <option value="">Choose an engine…</option>
            {options.map((o) => (
              <option key={o.v} value={o.v}>
                {o.label}
              </option>
            ))}
          </select>
        </label>

        <button
          type="button"
          onClick={swap}
          title="Swap baseline and target"
          className="h-9 px-2.5 rounded-lg border border-steel-2 bg-steel-1 text-mist hover:text-ink hover:border-steel-3 text-[13px]"
        >
          ⇄
        </button>

        <label className="flex-1 min-w-[260px] flex flex-col gap-1">
          <span className="text-mist text-[11.5px] font-semibold uppercase tracking-wide">Target (After)</span>
          <select value={t} onChange={(e) => setT(e.target.value)} className="w-full h-9 bg-steel-1 border border-steel-3 rounded-lg px-2.5 text-[13px]">
            <option value="">Choose an engine…</option>
            {options.map((o) => (
              <option key={o.v} value={o.v}>
                {o.label}
              </option>
            ))}
          </select>
        </label>

        <button
          type="submit"
          disabled={!b || !t}
          className="h-9 px-4 rounded-lg bg-ink text-steel-0 text-[13px] font-medium hover:opacity-90 disabled:opacity-40"
        >
          Compare →
        </button>
      </form>

      {diff.error && <ErrorNote error={diff.error} />}
      {!base || !target ? (
        <Empty title="Pick two engines to diff">Select a baseline and a target above, or use checkboxes on the Engines page.</Empty>
      ) : !diff.data ? (
        <Loading what="both engines" />
      ) : (
        <DiffView d={diff.data} />
      )}
    </div>
  );
}

function DiffView({ d }: { d: NonNullable<Awaited<ReturnType<typeof api.diff>>> }) {
  const x = d.diff;
  const heroKeys = ["duration_ms", "cost_usd", "input_bytes", "spill_bytes"];
  const heroMetrics = heroKeys
    .map((k) => x.metric_deltas.find((m) => m.metric === k))
    .filter((m): m is NonNullable<typeof m> => Boolean(m));

  return (
    <div className="space-y-6">
      {/* Delta KPI Cards */}
      {heroMetrics.length > 0 && (
        <section className="grid grid-cols-2 lg:grid-cols-4 gap-3">
          {heroMetrics.map((m) => {
            const f = METRIC_FMT[m.metric] ?? String;
            const worse = m.delta > 0;
            const same = m.delta === 0;
            return (
              <div key={m.metric} className="card p-4">
                <div className="flex items-center justify-between gap-2 mb-1">
                  <span className="text-[11.5px] font-medium text-mist">{METRIC_NAME[m.metric] ?? m.metric}</span>
                  {!same && (
                    <span
                      className={`px-2 py-0.5 rounded-full text-[11px] font-semibold num ${
                        worse ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]" : "bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)]"
                      }`}
                    >
                      {m.delta_pct != null ? `${m.delta > 0 ? "+" : ""}${m.delta_pct.toFixed(1)}%` : `${m.delta > 0 ? "+" : ""}${f(m.delta)}`}
                    </span>
                  )}
                </div>
                <div className="text-[22px] font-semibold num tracking-tight">{f(m.target)}</div>
                <div className="text-[12px] text-mist num mt-0.5">was {f(m.base)}</div>
              </div>
            );
          })}
        </section>
      )}

      {/* Totals */}
      <section>
        <h2 className="text-[15.5px] font-semibold mb-2.5">All Metric Deltas</h2>
        <div className="card overflow-x-auto">
          <table className="grid-table">
            <thead>
              <tr>
                <th>Metric</th>
                <th className="r">Baseline</th>
                <th className="r">Target</th>
                <th className="r">Delta</th>
              </tr>
            </thead>
            <tbody>
              {x.metric_deltas.map((m) => {
                const f = METRIC_FMT[m.metric] ?? String;
                const worse = m.delta > 0;
                return (
                  <tr key={m.metric}>
                    <td className="font-medium">{METRIC_NAME[m.metric] ?? m.metric}</td>
                    <td className="r num text-mist">{f(m.base)}</td>
                    <td className="r num font-medium">{f(m.target)}</td>
                    <td className="r num">
                      {m.delta === 0 ? (
                        <span className="text-mist">same</span>
                      ) : (
                        <span
                          className={`px-2 py-0.5 rounded-full text-[11.5px] font-semibold ${
                            worse ? "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]" : "bg-[var(--color-tint-ok)] text-[var(--color-ink-ok)]"
                          }`}
                        >
                          {m.delta_pct != null ? `${m.delta > 0 ? "+" : ""}${m.delta_pct.toFixed(1)}%` : `${m.delta > 0 ? "+" : ""}${f(m.delta)}`}
                        </span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>

      {/* Plan changes */}
      <section>
        <h2 className="text-[15.5px] font-semibold mb-2.5">Physical Plan Changes ({x.plan_diff.length})</h2>
        {x.plan_diff.length === 0 ? (
          <div className="card px-4 py-3.5 text-mist text-[13px]">The physical plans have the same operators and join strategies.</div>
        ) : (
          <ul className="space-y-3">
            {x.plan_diff.map((p) => (
              <li key={p.base_execution_id + "-" + p.target_execution_id} className="card p-4 border-l-4 border-l-[var(--color-heat-2)]">
                <div className="font-semibold text-[14px]">
                  Query #{p.base_execution_id} → Query #{p.target_execution_id}
                </div>
                {p.description && <div className="code text-[12px] text-mist truncate mt-0.5">{p.description.slice(0, 140)}</div>}
                <div className="mt-2 space-y-1 text-[12.5px]">
                  {p.join_strategy_changes.length > 0 && (
                    <div>
                      <span className="font-medium text-ink">Join strategy: </span>
                      <span className="text-[var(--color-heat-3)]">{p.join_strategy_changes.join("; ")}</span>
                    </div>
                  )}
                  {p.operators_added.length > 0 && (
                    <div className="text-[var(--color-ink-ok)]">
                      <span className="font-medium">+ Added: </span>
                      <span className="code">{p.operators_added.join(", ")}</span>
                    </div>
                  )}
                  {p.operators_removed.length > 0 && (
                    <div className="text-[var(--color-ink-fail)]">
                      <span className="font-medium">− Removed: </span>
                      <span className="code">{p.operators_removed.join(", ")}</span>
                    </div>
                  )}
                </div>
              </li>
            ))}
          </ul>
        )}
      </section>

      {/* Stage regressions */}
      <section>
        <h2 className="text-[15.5px] font-semibold mb-2.5">Stages That Got Slower ({x.stage_regressions.length})</h2>
        {x.stage_regressions.length === 0 ? (
          <div className="card px-4 py-3.5 text-mist text-[13px]">No matching stage regressed in duration.</div>
        ) : (
          <div className="card overflow-x-auto">
            <table className="grid-table">
              <thead>
                <tr>
                  <th>Stage</th>
                  <th className="r">Baseline</th>
                  <th className="r">Target</th>
                  <th className="r">Regression</th>
                </tr>
              </thead>
              <tbody>
                {x.stage_regressions.map((s) => (
                  <tr key={s.key}>
                    <td className="max-w-[460px] truncate" title={s.key}>
                      <span className="code text-mist mr-1.5">
                        #{s.base_stage_id}→#{s.target_stage_id}
                      </span>
                      {s.key}
                    </td>
                    <td className="r num text-mist">{ms(s.base_duration_ms)}</td>
                    <td className="r num font-medium">{ms(s.target_duration_ms)}</td>
                    <td className="r num text-fail font-semibold">+{ms(s.duration_delta_ms)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {/* Config diff */}
      <section>
        <h2 className="text-[15.5px] font-semibold mb-2.5">Spark Configuration Diff ({x.config_diff.length})</h2>
        {x.config_diff.length === 0 ? (
          <div className="card px-4 py-3.5 text-mist text-[13px]">Identical Spark configuration.</div>
        ) : (
          <div className="card overflow-x-auto">
            <table className="grid-table">
              <thead>
                <tr>
                  <th>Setting</th>
                  <th>Baseline</th>
                  <th>Target</th>
                </tr>
              </thead>
              <tbody>
                {x.config_diff.map((c) => (
                  <tr key={c.key}>
                    <td className="code font-medium break-all">{c.key}</td>
                    <td className="code text-mist break-all">{c.base ?? "unset"}</td>
                    <td className="code break-all text-ink">{c.target ?? "unset"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>

      {x.notes.length > 0 && <p className="text-mist text-[12.5px]">{x.notes.join(" ")}</p>}
    </div>
  );
}
