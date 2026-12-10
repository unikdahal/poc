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
  input_bytes: "Input",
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
  const options = (runs.data ?? []).map((r) => ({ v: r.attemptId ? `${r.id}/${r.attemptId}` : r.id, label: `${r.name} (${r.id}, ${when(r.startTime)})` }));

  return (
    <div className="max-w-[1100px]">
      <h1 className="text-[28px] font-semibold tracking-tight mb-1">Compare two runs</h1>
      <p className="text-mist mb-5 max-w-[72ch]">See what changed between a good run and a slow one: configuration, totals, join strategies and the stages that got slower.</p>
      <form
        className="flex flex-wrap gap-3 items-end mb-8"
        onSubmit={(e) => {
          e.preventDefault();
          navigate(`/compare?base=${encodeURIComponent(b)}&target=${encodeURIComponent(t)}`);
        }}
      >
        <label className="flex flex-col gap-1">
          <span className="text-mist text-[13px]">Before</span>
          <select value={b} onChange={(e) => setB(e.target.value)} className="w-[420px] bg-steel-1 border border-steel-3 rounded-md px-2 py-1.5">
            <option value="">Choose a run</option>
            {options.map((o) => (
              <option key={o.v} value={o.v}>
                {o.label}
              </option>
            ))}
          </select>
        </label>
        <label className="flex flex-col gap-1">
          <span className="text-mist text-[13px]">After</span>
          <select value={t} onChange={(e) => setT(e.target.value)} className="w-[420px] bg-steel-1 border border-steel-3 rounded-md px-2 py-1.5">
            <option value="">Choose a run</option>
            {options.map((o) => (
              <option key={o.v} value={o.v}>
                {o.label}
              </option>
            ))}
          </select>
        </label>
        <button type="submit" disabled={!b || !t} className="px-4 py-1.5 rounded-md bg-heat-3 text-steel-0 font-medium disabled:opacity-40">
          Compare runs
        </button>
      </form>
      {diff.error && <ErrorNote error={diff.error} />}
      {!base || !target ? (
        <Empty title="Pick two runs">Start from the runs list, or choose a before and an after above.</Empty>
      ) : !diff.data ? (
        <Loading what="both runs" />
      ) : (
        <DiffView d={diff.data} />
      )}
    </div>
  );
}

function DiffView({ d }: { d: NonNullable<Awaited<ReturnType<typeof api.diff>>> }) {
  const x = d.diff;
  return (
    <div className="space-y-10">
      <section>
        <h2 className="text-[17px] font-medium mb-3">Totals</h2>
        <table className="grid-table">
          <thead>
            <tr>
              <th>Metric</th>
              <th className="r">Before</th>
              <th className="r">After</th>
              <th className="r">Change</th>
            </tr>
          </thead>
          <tbody>
            {x.metric_deltas.map((m) => {
              const f = METRIC_FMT[m.metric] ?? String;
              const worse = m.delta > 0;
              return (
                <tr key={m.metric}>
                  <td>{METRIC_NAME[m.metric] ?? m.metric}</td>
                  <td className="r num text-mist">{f(m.base)}</td>
                  <td className="r num">{f(m.target)}</td>
                  <td className="r num" style={{ color: m.delta === 0 ? undefined : worse ? "#ea7426" : "#6fbf8e" }}>
                    {m.delta === 0 ? "same" : m.delta_pct != null ? `${m.delta > 0 ? "+" : ""}${m.delta_pct.toFixed(1)}%` : f(m.delta)}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </section>
      <section>
        <h2 className="text-[17px] font-medium mb-3">Plan changes</h2>
        {x.plan_diff.length === 0 ? (
          <p className="text-mist">The physical plans have the same operators.</p>
        ) : (
          <ul className="space-y-4">
            {x.plan_diff.map((p) => (
              <li key={p.base_execution_id + "-" + p.target_execution_id} className="border-l-2 border-heat-2 pl-4">
                <div className="font-medium">
                  Query {p.base_execution_id} to query {p.target_execution_id}
                  {p.description && <span className="text-mist font-normal">: {p.description.slice(0, 120)}</span>}
                </div>
                {p.join_strategy_changes.length > 0 && <div>Join strategy: {p.join_strategy_changes.join("; ")}</div>}
                {p.operators_added.length > 0 && <div className="text-mist">Added: {p.operators_added.join(", ")}</div>}
                {p.operators_removed.length > 0 && <div className="text-mist">Removed: {p.operators_removed.join(", ")}</div>}
              </li>
            ))}
          </ul>
        )}
      </section>
      <section>
        <h2 className="text-[17px] font-medium mb-3">Stages that got slower</h2>
        {x.stage_regressions.length === 0 ? (
          <p className="text-mist">No matching stage took longer.</p>
        ) : (
          <table className="grid-table">
            <thead>
              <tr>
                <th>Stage</th>
                <th className="r">Before</th>
                <th className="r">After</th>
                <th className="r">Slower by</th>
              </tr>
            </thead>
            <tbody>
              {x.stage_regressions.map((s) => (
                <tr key={s.key}>
                  <td className="max-w-[460px] truncate" title={s.key}>
                    {s.base_stage_id} to {s.target_stage_id}: {s.key}
                  </td>
                  <td className="r num text-mist">{ms(s.base_duration_ms)}</td>
                  <td className="r num">{ms(s.target_duration_ms)}</td>
                  <td className="r num text-heat-3">{ms(s.duration_delta_ms)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>
      <section>
        <h2 className="text-[17px] font-medium mb-3">Configuration</h2>
        {x.config_diff.length === 0 ? (
          <p className="text-mist">Same Spark configuration.</p>
        ) : (
          <table className="grid-table">
            <thead>
              <tr>
                <th>Setting</th>
                <th>Before</th>
                <th>After</th>
              </tr>
            </thead>
            <tbody>
              {x.config_diff.map((c) => (
                <tr key={c.key}>
                  <td className="code break-all">{c.key}</td>
                  <td className="code text-mist break-all">{c.base ?? "unset"}</td>
                  <td className="code break-all">{c.target ?? "unset"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>
      {x.notes.length > 0 && <p className="text-mist text-[13px]">{x.notes.join(" ")}</p>}
    </div>
  );
}
