import type { Diagnostics } from "../api";
import { bytes, categoryName, errorParts, ms } from "../format";
import { useLoad } from "../hooks";
import { searchQueries, statementPath, type QueryRow } from "../queries";
import { MAX_WINDOW_MS } from "./TimeWindowPicker";
import { SqlHighlight } from "./SqlHighlight";
import { Link, SeverityMark } from "./ui";

/** The engine's statements in its last 24 hours, slowest first. */
function useSlowest(id: string, attempt: string | null, start: number, end: number) {
  const to = end + 1000;
  const from = Math.max(start - 60_000, to - MAX_WINDOW_MS);
  const slowest = useLoad(
    () => searchQueries({ app: id, from, to, q: "", user: "", state: "", minDurationMs: 0, sort: "duration", limit: 5 }).catch(() => null),
    [id, attempt, from, to],
  );
  return { from, to, ...slowest };
}

function failedCount(states: [string, number][] | undefined) {
  return states?.find(([s]) => s === "FAILED")?.[1] ?? 0;
}

/**
 * The first thing to read on an engine: what the diagnosis found and which
 * statements took longest, each a click from the evidence.
 */
export function Attention({ id, attempt, start, end, report, onStage, onHealth }: {
  id: string;
  attempt: string | null;
  start: number;
  end: number;
  report: Diagnostics | null;
  onStage: (s: string) => void;
  onHealth: () => void;
}) {
  const slow = useSlowest(id, attempt, start, end);
  const hits: QueryRow[] = (slow.data?.hits ?? []).filter((h) => h.appId === id && (h.attemptId ?? null) === attempt);
  const failed = failedCount(slow.data?.facets.states);
  const findings = report?.findings ?? [];
  const top = findings.slice(0, 3);
  const max = Math.max(1, ...hits.map((h) => h.durationMs ?? 0));
  const window = new URLSearchParams({ app: id, from: String(slow.from), to: String(slow.to) });

  return (
    <div className={`grid gap-5 mb-5 ${hits.length ? "lg:grid-cols-2" : ""}`}>
      <section className="card p-5 min-w-0" aria-label="Needs attention">
        <div className="flex items-baseline justify-between gap-3 mb-3">
          <h2 className="text-[15.5px] font-semibold tracking-tight">Needs attention</h2>
          {findings.length > 0 && <button className="text-[12.5px] text-cool font-medium hover:underline" onClick={onHealth}>{findings.length === 1 ? "Details" : `All ${findings.length} findings`}</button>}
        </div>
        {!report ? (
          <div className="space-y-2" role="status" aria-label="Loading diagnosis"><div className="skeleton h-9" /><div className="skeleton h-9" /></div>
        ) : (
          <ul className="divide-y divide-steel-2">
            {failed > 0 && (
              <li className="attention-row">
                <SeverityMark severity="CRITICAL" />
                <div className="min-w-0">
                  <div className="font-medium">{failed} failed {failed === 1 ? "query" : "queries"}</div>
                  <div className="text-mist text-[12px]">Grouped by cause, with the latest error of each</div>
                </div>
                <Link className="control" to={`/failures?${window}`}>Group failures</Link>
              </li>
            )}
            {top.map((f) => (
              <li key={f.id} className="attention-row">
                <SeverityMark severity={f.severity} />
                <div className="min-w-0">
                  <div className="font-medium break-words">{f.title}</div>
                  <div className="text-mist text-[12px]">{categoryName[f.category]}{f.estimated_savings_pct != null && f.estimated_savings_pct >= 1 && ` · up to ${f.estimated_savings_pct.toFixed(0)}% saving`}</div>
                </div>
                {f.stage_id != null
                  ? <button className="control" onClick={() => onStage(`${f.stage_id}.${f.stage_attempt_id ?? 0}`)}>Stage {f.stage_id}</button>
                  : <button className="control" onClick={onHealth}>Details</button>}
              </li>
            ))}
            {!failed && top.length === 0 && (
              <li className="text-[13px] text-mist py-1">
                No failed queries, and none of the checks fired: skew, spill, lost executors, small files, idle cores, missed broadcasts.
              </li>
            )}
          </ul>
        )}
      </section>

      {hits.length > 0 && (
        <section className="card p-5 min-w-0" aria-label="Slowest queries">
          <div className="flex items-baseline justify-between gap-3 mb-3">
            <h2 className="text-[15.5px] font-semibold tracking-tight">Slowest queries</h2>
            <Link className="text-[12.5px] text-cool font-medium hover:underline" to={`/?${window}&sort=duration`}>All {slow.data!.matched} {slow.data!.matched === 1 ? "query" : "queries"}</Link>
          </div>
          <ol className="-mx-2">
            {hits.map((h) => (
              <li key={statementPath(h)}>
                <Link to={`/queries/${statementPath(h)}`} className="slow-query">
                  <span className="truncate"><SqlHighlight sql={h.sqlHead.replace(/\s+/g, " ")} maxChars={160} /></span>
                  <span className="num font-semibold text-right">{ms(h.durationMs)}</span>
                  <span className="slow-bar"><i style={{ width: `${((h.durationMs ?? 0) / max) * 100}%`, background: h.state === "FAILED" ? "var(--color-fail)" : undefined }} /></span>
                  <span className={`truncate text-[11.5px] ${h.state === "FAILED" ? "text-fail" : "text-mist"}`}>
                    {h.state === "FAILED" ? (h.error ? errorParts(h.error).summary : "Failed") : `${h.user ?? h.sparkUser} · read ${bytes(h.inputBytes)}${h.spillBytes ? ` · spilled ${bytes(h.spillBytes)}` : ""}`}
                  </span>
                </Link>
              </li>
            ))}
          </ol>
        </section>
      )}
    </div>
  );
}
