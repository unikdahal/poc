import { useState } from "react";
import { api, appBase } from "../api";
import { bytes, count, heat, ms, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate } from "../router";
import { Empty, ErrorNote, Link, Loading, SeverityMark } from "../components/ui";

// ----------------------------------------------------------------- pipelines

export function PipelinesPage({ path }: { path: string }) {
  const fp = decodeURIComponent(path.split("/")[2] ?? "");
  const list = useLoad(api.pipelines, []);
  if (fp) return <PipelineTrends fp={fp} />;
  return (
    <div className="max-w-[1100px]">
      <h1 className="text-[28px] font-semibold tracking-tight mb-1">Pipelines</h1>
      <p className="text-mist mb-6 max-w-[72ch]">
        Runs are grouped by application name with dates and numbers ignored, so a nightly job's runs line up as one pipeline.
      </p>
      {list.error && <ErrorNote error={list.error} />}
      {!list.data ? (
        <Loading what="pipelines" />
      ) : list.data.length === 0 ? (
        <Empty title="No pipelines yet">Pipelines appear once runs have been analysed.</Empty>
      ) : (
        <table className="grid-table">
          <thead>
            <tr>
              <th>Pipeline</th>
              <th className="r">Runs</th>
              <th className="r">Total est. cost</th>
              <th>Last run</th>
            </tr>
          </thead>
          <tbody>
            {list.data.map((p) => (
              <tr key={p.fingerprint} className="cursor-pointer" onClick={() => navigate(`/pipelines/${encodeURIComponent(p.fingerprint)}`)}>
                <td className="font-medium">{p.fingerprint}</td>
                <td className="r num">{p.runs}</td>
                <td className="r num">{usd(p.totalCostUsd)}</td>
                <td className="num text-mist">{when(p.lastRun)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

type Metric = "durationMs" | "costUsd" | "inputBytes" | "shuffleBytes" | "spillBytes";
const METRICS: { id: Metric; label: string; fmt: (v: number) => string }[] = [
  { id: "durationMs", label: "Duration", fmt: ms },
  { id: "costUsd", label: "Est. cost", fmt: usd },
  { id: "inputBytes", label: "Input", fmt: bytes },
  { id: "shuffleBytes", label: "Shuffle", fmt: bytes },
  { id: "spillBytes", label: "Spill", fmt: bytes },
];

function PipelineTrends({ fp }: { fp: string }) {
  const [days, setDays] = useState(30);
  const [metric, setMetric] = useState<Metric>("durationMs");
  const t = useLoad(() => api.trends(fp, days), [fp, days]);
  const m = METRICS.find((x) => x.id === metric)!;
  const runs = t.data?.runs ?? [];
  const vals = runs.map((r) => Number(r[metric] ?? 0));
  const max = Math.max(1e-9, ...vals);
  const W = 900;
  const H = 220;
  const bw = Math.min(W / Math.max(runs.length, 1), 40);
  return (
    <div className="max-w-[1100px]">
      <div className="text-mist text-[13px] mb-1">
        <Link to="/pipelines" className="hover:text-ink">
          Pipelines
        </Link>
      </div>
      <h1 className="text-[28px] font-semibold tracking-tight mb-4">{fp}</h1>
      <div className="flex gap-6 mb-4 text-[13px]">
        <div className="flex gap-1" role="radiogroup" aria-label="Metric">
          {METRICS.map((x) => (
            <button key={x.id} role="radio" aria-checked={metric === x.id} onClick={() => setMetric(x.id)} className={`px-2.5 py-1 rounded ${metric === x.id ? "bg-steel-2" : "text-mist hover:text-ink"}`}>
              {x.label}
            </button>
          ))}
        </div>
        <div className="flex gap-1 ml-auto" role="radiogroup" aria-label="Period">
          {[30, 90, 0].map((d) => (
            <button key={d} role="radio" aria-checked={days === d} onClick={() => setDays(d)} className={`px-2.5 py-1 rounded ${days === d ? "bg-steel-2" : "text-mist hover:text-ink"}`}>
              {d ? `${d} days` : "All"}
            </button>
          ))}
        </div>
      </div>
      {t.error && <ErrorNote error={t.error} />}
      {!t.data ? (
        <Loading what="runs" />
      ) : runs.length === 0 ? (
        <Empty title="No runs in this period">Choose a longer period.</Empty>
      ) : (
        <>
          <svg viewBox={`0 -16 ${W} ${H + 36}`} width="100%" role="img" aria-label={`${m.label} per run`}>
            {runs.map((r, i) => {
              const v = vals[i];
              const h = Math.max(1, (v / max) * H);
              return (
                <g key={r.appId + r.attemptId} className="cursor-pointer" onClick={() => navigate(`/history/${appBase(r.appId, r.attemptId || null)}/`)}>
                  <title>{`${r.appId}: ${m.fmt(v)} (${when(r.startTime)})`}</title>
                  <rect x={i * bw + bw * 0.15} y={H - h} width={Math.max(1, bw * 0.7)} height={h} fill={heat(0.25 + 0.75 * (v / max))} />
                  {r.severity === "CRITICAL" && <rect x={i * bw + bw * 0.15} y={H + 6} width={Math.max(1, bw * 0.7)} height={3} fill="#ea7426" />}
                  {runs.length <= 30 && (
                    <text x={i * bw + bw / 2} y={H - h - 6} textAnchor="middle" fontSize={11} fill="var(--color-faint)">
                      {m.fmt(v)}
                    </text>
                  )}
                </g>
              );
            })}
          </svg>
          <p className="text-[12.5px] text-mist mb-6">One bar per run, oldest on the left. An orange tick marks runs with critical findings.</p>
          <table className="grid-table">
            <thead>
              <tr>
                <th aria-label="Severity" />
                <th>Run</th>
                <th>Started</th>
                <th className="r">Duration</th>
                <th className="r">Est. cost</th>
                <th className="r">Input</th>
                <th className="r">Spill</th>
              </tr>
            </thead>
            <tbody>
              {[...runs].reverse().map((r) => (
                <tr key={r.appId + r.attemptId} className="cursor-pointer" onClick={() => navigate(`/history/${appBase(r.appId, r.attemptId || null)}/`)}>
                  <td>
                    <SeverityMark severity={r.severity} />
                  </td>
                  <td>{r.appId}</td>
                  <td className="num text-mist">{when(r.startTime)}</td>
                  <td className="r num">{ms(r.durationMs)}</td>
                  <td className="r num">{usd(r.costUsd)}</td>
                  <td className="r num text-mist">{bytes(r.inputBytes)}</td>
                  <td className="r num text-mist">{bytes(r.spillBytes)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </>
      )}
    </div>
  );
}

// -------------------------------------------------------------------- tables

export function TablesPage({ path }: { path: string }) {
  const name = decodeURIComponent(path.split("/")[2] ?? "");
  const list = useLoad(api.tables, []);
  const [filter, setFilter] = useState("");
  if (name) return <TableRuns name={name} />;
  const rows = (list.data ?? []).filter((t) => t.table.toLowerCase().includes(filter.toLowerCase()));
  return (
    <div className="max-w-[1100px]">
      <h1 className="text-[28px] font-semibold tracking-tight mb-1">Tables</h1>
      <p className="text-mist mb-5 max-w-[72ch]">Every table a SQL query read or wrote, taken from the physical plans. Open one to see which runs touched it.</p>
      <input
        aria-label="Filter tables"
        value={filter}
        onChange={(e) => setFilter(e.target.value)}
        placeholder="Filter tables"
        className="w-80 mb-5 bg-steel-1 border border-steel-3 rounded-md px-3 py-1.5 placeholder:text-mist/70"
      />
      {list.error && <ErrorNote error={list.error} />}
      {!list.data ? (
        <Loading what="tables" />
      ) : rows.length === 0 ? (
        <Empty title="No tables found">Tables appear when analysed runs contain SQL scans or writes.</Empty>
      ) : (
        <table className="grid-table">
          <thead>
            <tr>
              <th>Table</th>
              <th className="r">Read by</th>
              <th className="r">Written by</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((t) => (
              <tr key={t.table} className="cursor-pointer" onClick={() => navigate(`/tables/${encodeURIComponent(t.table)}`)}>
                <td className="code break-all">{t.table}</td>
                <td className="r num">{t.readRuns ? `${count(t.readRuns)} queries` : ""}</td>
                <td className="r num">{t.writeRuns ? `${count(t.writeRuns)} queries` : ""}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

function TableRuns({ name }: { name: string }) {
  const r = useLoad(() => api.tableRuns(name), [name]);
  return (
    <div className="max-w-[1100px]">
      <div className="text-mist text-[13px] mb-1">
        <Link to="/tables" className="hover:text-ink">
          Tables
        </Link>
      </div>
      <h1 className="text-[24px] font-semibold mb-5 code break-all">{name}</h1>
      {r.error && <ErrorNote error={r.error} />}
      {!r.data ? (
        <Loading what="runs" />
      ) : (
        <table className="grid-table">
          <thead>
            <tr>
              <th aria-label="Severity" />
              <th>Run</th>
              <th>Started</th>
              <th>Use</th>
              <th className="r">Duration</th>
              <th className="r">Est. cost</th>
            </tr>
          </thead>
          <tbody>
            {r.data.runs.map((x) => {
              const modes = [...new Set(x.uses.map((u) => (u.mode === "write" ? "writes" : "reads")))].join(" and ");
              return (
                <tr key={x.appId + x.attemptId} className="cursor-pointer" onClick={() => navigate(`/history/${appBase(x.appId, x.attemptId || null)}/SQL/`)}>
                  <td>
                    <SeverityMark severity={x.severity} />
                  </td>
                  <td>
                    <div className="font-medium">{x.name}</div>
                    <div className="text-mist text-[12.5px]">{x.appId}</div>
                  </td>
                  <td className="num text-mist">{when(x.startTime)}</td>
                  <td>
                    {modes} in {x.uses.length === 1 ? `query ${x.uses[0].executionId}` : `${x.uses.length} queries`}
                  </td>
                  <td className="r num">{ms(x.durationMs)}</td>
                  <td className="r num">{usd(x.costUsd)}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
    </div>
  );
}
