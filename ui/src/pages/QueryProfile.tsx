import { lazy, Suspense, useEffect, useMemo, useState } from "react";
import { appBase } from "../api";
import { bytes, count, ms, tableName, usd } from "../format";
import { getRuns, getStatement, type QueryDetail, type QueryRow } from "../queries";
import { navigate } from "../router";
import { Link } from "../components/ui";
import { ErrorBox, StateDot } from "./QueryHistory";

const QueryGraph = lazy(() => import("../components/QueryGraph").then((m) => ({ default: m.QueryGraph })));

function parseRoute(path: string) {
  const [, , app, att, key] = path.split("/").map(decodeURIComponent);
  return { appId: app, attemptId: att === "_" ? null : att, key };
}

function startOfDay(t: number) {
  const d = new Date(t);
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}

export function QueryProfilePage({ path }: { path: string }) {
  const ref = parseRoute(path);
  const [q, setQ] = useState<QueryDetail | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [similar, setSimilar] = useState<QueryRow[]>([]);
  useEffect(() => {
    let live = true;
    getStatement(ref, true)
      .then((d) => {
        if (!live) return;
        setQ(d);
        return getRuns(d.fingerprint, d.submitted, 60).then((r) => live && setSimilar(r));
      })
      .catch((e) => live && setErr(String(e?.message ?? e)));
    return () => {
      live = false;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [path]);

  const ranked = useMemo(() => {
    const ns = (q?.plan?.nodes ?? []).filter((n) => !n.isCluster && n.heat.timeMs > 0);
    const total = ns.reduce((s, n) => s + n.heat.timeMs, 0) || 1;
    return ns
      .map((n) => ({ n, share: n.heat.timeMs / total }))
      .sort((a, b) => b.share - a.share)
      .slice(0, 6);
  }, [q]);

  if (err)
    return (
      <div className="px-8 py-10 max-w-xl">
        <h1 className="text-[16px] font-medium mb-1">This statement can't be shown</h1>
        <p className="text-mist">{err}</p>
        <Link to="/" className="text-cool hover:underline">
          Back to query history
        </Link>
      </div>
    );
  if (!q) return <div className="px-8 py-10 text-mist">Loading the statement…</div>;
  const sample = q.sample === true;
  const stats: [string, string, string?][] = [
    ["Duration", q.durationMs != null ? ms(q.durationMs) : "running"],
    ["Data read", bytes(q.inputBytes), `${count(q.inputRecords)} rows`],
    ["Shuffled", bytes(q.shuffleReadBytes)],
    ["Spilled to disk", q.spillBytes ? bytes(q.spillBytes) : "none"],
    ["Tasks", count(q.tasks), q.failedTasks ? `${q.failedTasks} failed` : undefined],
    ["CPU time", ms(q.cpuTimeMs)],
    ["Compute cost", q.costUsd > 0 ? usd(q.costUsd) : "–"],
  ];
  const simDur = similar.map((s) => s.durationMs ?? 0).sort((a, b) => a - b);
  // cap at 3x the median so a few very slow runs don't flatten the rest; those are drawn clipped
  const medSim = simDur[Math.floor(simDur.length / 2)] ?? 1;
  const maxSim = Math.max(1, Math.min(simDur[simDur.length - 1] ?? 1, 3 * medSim), q.durationMs ?? 0);
  return (
    <div className="px-8 py-6 max-w-[1440px]">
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
        <div className="flex gap-2">
          <button className="px-3 py-1.5 rounded-md border border-steel-3 text-[13px]" onClick={() => navigate(`/?day=${startOfDay(q.submitted)}&fp=${q.fingerprint}`)}>
            All runs of this query
          </button>
          <button className="px-3 py-1.5 rounded-md bg-ink text-steel-0 text-[13px] font-medium" onClick={() => navigator.clipboard?.writeText(q.sql)}>
            Copy SQL
          </button>
        </div>
      </header>

      <div className="grid grid-cols-[minmax(0,1fr)_minmax(0,1fr)] gap-6 mb-6">
        <section aria-label="SQL">
          <pre className="code text-[12.5px] leading-[1.6] bg-steel-1 border border-steel-2 rounded-md p-4 whitespace-pre-wrap break-words h-full max-h-[260px] overflow-auto">{q.sql}</pre>
        </section>
        <section aria-label="Totals" className="grid grid-cols-4 gap-px bg-steel-2 border border-steel-2 rounded-md overflow-hidden self-start">
          {stats.map(([k, v, sub]) => (
            <div key={k} className="bg-steel-0 px-4 py-3">
              <div className="text-[12px] text-mist">{k}</div>
              <div className="num text-[19px] font-medium leading-tight mt-0.5">{v}</div>
              {sub && <div className="text-[12px] text-mist num">{sub}</div>}
            </div>
          ))}
          <div className="bg-steel-0 px-4 py-3">
            <div className="text-[12px] text-mist">Tables</div>
            <ul className="text-[12px] code leading-[1.45] mt-1">
              {q.tablesRead.map((t) => (
                <li key={t} className="truncate" title={t}>
                  {tableName(t)}
                </li>
              ))}
              {q.tablesWritten.map((t) => (
                <li key={t} className="truncate text-[var(--color-heat-4)]" title={`${t} (written)`}>
                  {tableName(t)}
                </li>
              ))}
              {q.tablesRead.length + q.tablesWritten.length === 0 && <li>–</li>}
            </ul>
          </div>
        </section>
      </div>

      {q.error && <ErrorBox message={q.error} title="Why it failed" className="mb-6" />}

      <div className="grid grid-cols-[300px_minmax(0,1fr)] gap-6 mb-8">
        <section aria-label="Where the time went">
          <h2 className="text-[15px] font-semibold mb-1">Where the time went</h2>
          <p className="text-[12.5px] text-mist mb-3">Share of operator time across all tasks</p>
          {ranked.length === 0 && <p className="text-[13px] text-mist">The plan's operators recorded no time for this run.</p>}
          <ol className="space-y-2.5">
            {ranked.map(({ n, share }) => (
              <li key={n.id}>
                <div className="flex justify-between text-[13px] gap-2">
                  <span className="truncate">{n.name}</span>
                  <span className="num font-medium">{Math.round(share * 100)}%</span>
                </div>
                <div className="h-1.5 rounded-full bg-steel-2 mt-1">
                  <div className="h-1.5 rounded-full" style={{ width: `${share * 100}%`, background: share > 0.25 ? "#c4421b" : share > 0.1 ? "#e3762d" : "#f2b35c" }} />
                </div>
                <div className="text-[12px] text-mist mt-0.5 num">
                  {ms(n.heat.timeMs)}
                  {n.heat.spillBytes > 0 && `, spilled ${bytes(n.heat.spillBytes)}`}
                  {n.heat.rows > 0 && `, ${count(n.heat.rows)} rows`}
                </div>
              </li>
            ))}
          </ol>
          {ranked[0]?.n.name === "SortMergeJoin" && (
            <div className="mt-5 text-[13px] border-l-2 border-[#e3762d] pl-3">
              <div className="font-medium">Most time is in a sort-merge join</div>
              <p className="text-mist mt-0.5">
                If one side is small enough to fit under <span className="code text-[12px]">spark.sql.autoBroadcastJoinThreshold</span>, a broadcast join skips the shuffle and the
                sort. Check the rows each side's scan produced in the plan.
              </p>
            </div>
          )}
        </section>
        <section aria-label="Query plan">
          <h2 className="text-[15px] font-semibold mb-3">Plan</h2>
          {q.plan ? (
            <Suspense fallback={<div className="text-mist">Loading the plan…</div>}>
              <QueryGraph graph={q.plan} onStage={(s) => navigate(`/history/${appBase(q.appId, q.attemptId)}/stages/?stage=${s}`)} />
            </Suspense>
          ) : (
            <p className="text-mist max-w-prose">{q.planNote ?? "No plan was recorded for this statement."}</p>
          )}
        </section>
      </div>

      {similar.length > 1 && (
        <section aria-label="Earlier runs of this query">
          <h2 className="text-[15px] font-semibold mb-1">Earlier runs of this query</h2>
          <p className="text-[12.5px] text-mist mb-3">Statements with the same text apart from literals, oldest on the left. This run is blue.</p>
          <svg viewBox={`0 0 ${similar.length * 16} 90`} overflow="visible" className="w-full h-[90px]" preserveAspectRatio="none" role="img" aria-label="Durations of earlier runs">
            {similar.map((s, i) => {
              const h = Math.max(2, Math.min(1, (s.durationMs ?? 0) / maxSim) * 84);
              const me = s.key === q.key;
              return (
                <rect key={s.key} x={i * 16 + 3} y={88 - h} width={10} height={h} rx={1.5} fill={me ? "var(--color-cool)" : s.state === "FAILED" ? "var(--color-fail)" : "var(--color-faint)"}>
                  <title>{`${new Date(s.submitted).toLocaleTimeString()}: ${ms(s.durationMs)}${(s.durationMs ?? 0) > maxSim ? " (clipped)" : ""}`}</title>
                </rect>
              );
            })}
          </svg>
          <div className="text-[12px] text-mist mt-1 num">
            This run took {ms(q.durationMs)}; the median of {similar.length} runs is {ms([...similar].map((s) => s.durationMs ?? 0).sort((a, b) => a - b)[Math.floor(similar.length / 2)])}.
          </div>
        </section>
      )}
    </div>
  );
}
