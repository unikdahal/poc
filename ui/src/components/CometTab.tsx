import { SearchInput } from "./SearchInput";
import { useMemo, useState } from "react";
import { api, type CometReport } from "../api";
import { count, ms } from "../format";
import { useLoad } from "../hooks";
import { CopyButton, Empty, ErrorNote, Loading } from "./ui";

const CATEGORY_STYLE: Record<string, string> = {
  "Disabled by Config": "bg-[var(--color-tint-cool)] text-cool",
  "Incompatible Cast / ANSI": "bg-[var(--color-tint-heat)] text-[var(--color-heat-3)]",
  "Shuffle Fallback": "bg-[var(--color-tint-mark)] text-[var(--color-ink-mark)]",
  "Scan / Format": "bg-[var(--color-tint-cool)] text-cool",
  "Unsupported Data Type": "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]",
  "Unsupported Expression": "bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)]",
  "Unsupported Operator": "bg-[var(--color-tint-heat)] text-[var(--color-heat-3)]",
};

export function CometTab({
  id,
  attempt,
  running,
  onQuery,
}: {
  id: string;
  attempt: string | null;
  running: boolean;
  onQuery: (executionId: number) => void;
}) {
  const { data, error } = useLoad<CometReport>(
    () => api.comet(id, attempt),
    [id, attempt],
    running ? 10_000 : undefined,
  );
  const [catFilter, setCatFilter] = useState<string>("all");
  const [search, setSearch] = useState("");
  const [copiedFlag, setCopiedFlag] = useState(false);
  const [execLimit, setExecLimit] = useState(100);

  const categories = useMemo(() => {
    if (!data) return [];
    const counts = new Map<string, number>();
    for (const r of data.reasons) {
      counts.set(r.category, (counts.get(r.category) ?? 0) + r.occurrences);
    }
    return [...counts.entries()].sort((a, b) => b[1] - a[1]);
  }, [data]);

  const filteredReasons = useMemo(() => {
    if (!data) return [];
    const q = search.trim().toLowerCase();
    return data.reasons.filter((r) => {
      if (catFilter !== "all" && r.category !== catFilter) return false;
      if (!q) return true;
      return (
        r.reason.toLowerCase().includes(q) ||
        r.category.toLowerCase().includes(q) ||
        r.operators.some((o) => o.toLowerCase().includes(q))
      );
    });
  }, [data, catFilter, search]);

  if (error) return <ErrorNote error={error} />;
  if (!data) return <Loading what="DataFusion Comet fallback analysis" />;

  if (!data.detected) {
    return (
      <Empty title="DataFusion Comet was not detected in this application">
        No spark.comet.* settings, CometPlugin entries, Comet* physical operators, or COMET: fallback annotations were found in the event log.
      </Empty>
    );
  }

  const s = data.summary;
  const opTotal = Math.max(1, s.nativeOps + s.jvmOps + s.transitionOps);
  const nativeBarPct = (s.nativeOps / opTotal) * 100;
  const transBarPct = (s.transitionOps / opTotal) * 100;
  const jvmBarPct = (s.jvmOps / opTotal) * 100;

  return (
    <div className="space-y-6">
      {/* Callout when explainFallback is disabled */}
      {!data.explainFallbackEnabled && data.reasons.length === 0 && (
        <div className="rounded-lg border border-[var(--color-line-heat)] bg-[var(--color-tint-heat)] px-4 py-3 text-[13px] flex flex-wrap items-center justify-between gap-3">
          <div>
            <div className="font-semibold text-[var(--color-heat-3)]">
              Enable exact fallback reasons in Comet
            </div>
            <p className="text-mist mt-0.5">
              Operator coverage and Columnar↔Row transitions are shown below, but{" "}
              <span className="code text-[12px]">spark.comet.explainFallback.enabled</span> was not set to{" "}
              <span className="code text-[12px]">true</span>. Enable it to record exact{" "}
              <span className="code text-[12px]">COMET:</span> fallback explanations in Spark event logs.
            </p>
          </div>
          <button
            type="button"
            onClick={() => {
              navigator.clipboard?.writeText("--conf spark.comet.explainFallback.enabled=true");
              setCopiedFlag(true);
              setTimeout(() => setCopiedFlag(false), 1500);
            }}
            className="px-3 py-1.5 rounded-md border border-steel-3 bg-steel-0 text-[12px] font-medium hover:border-ink shrink-0"
          >
            {copiedFlag ? "Copied flag" : "Copy --conf flag"}
          </button>
        </div>
      )}

      {/* Developer export bar */}
      <div className="flex flex-wrap items-center justify-between gap-2 text-[12px]">
        <div className="text-mist">
          DataFusion Comet analysis for <span className="code text-ink">{id}</span>
        </div>
        <div className="flex items-center gap-2">
          <CopyButton
            label="Copy Markdown"
            copiedLabel="Copied report"
            className="px-2.5 py-1 text-[12px]"
            text={[
              `### DataFusion Comet Report — \`${id}\``,
              `- **Native coverage**: ${s.nativeOpPct.toFixed(1)}% (${count(s.nativeOps)} native / ${count(s.jvmOps)} JVM / ${count(s.transitionOps)} transitions)`,
              `- **Fallback reasons**: ${data.reasons.length} unique across ${data.executions.length} SQL executions`,
              ...(data.reasons.slice(0, 8).map((r) => `- **[${r.category}]** (${r.occurrences}×): ${r.reason}`)),
            ].join("\n")}
          />
          <button
            type="button"
            onClick={() => {
              const blob = new Blob([JSON.stringify(data, null, 2)], { type: "application/json;charset=utf-8" });
              const url = URL.createObjectURL(blob);
              const a = document.createElement("a");
              a.href = url;
              a.download = `comet-${id}.json`;
              document.body.appendChild(a);
              a.click();
              a.remove();
              URL.revokeObjectURL(url);
            }}
            className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-ink font-medium"
          >
            Export JSON ↓
          </button>
        </div>
      </div>

      {/* Top KPI Cards */}
      <section className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <div className="rounded-lg border border-steel-2 bg-steel-0 px-4 py-3">
          <div className="text-[12px] text-mist">Native operator coverage</div>
          <div className="num text-[24px] font-semibold mt-0.5 text-emerald-600 dark:text-emerald-400">
            {s.nativeOpPct.toFixed(1)}%
          </div>
          <div className="text-[12px] text-mist num">
            {count(s.nativeOps)} native · {count(s.jvmOps)} JVM
            {s.nativeTimePct != null && ` · ${s.nativeTimePct.toFixed(0)}% of op time`}
          </div>
        </div>

        <div className="rounded-lg border border-steel-2 bg-steel-0 px-4 py-3">
          <div className="text-[12px] text-mist">JVM ↔ Native transitions</div>
          <div className="num text-[24px] font-semibold mt-0.5 text-amber-600 dark:text-amber-400">
            {count(s.transitionOps)}
          </div>
          <div className="text-[12px] text-mist num">
            {s.transitionTimeMs > 0 ? `${ms(s.transitionTimeMs)} conversion time` : "CometColumnarToRow / SparkToColumnar"}
          </div>
        </div>

        <div className="rounded-lg border border-steel-2 bg-steel-0 px-4 py-3">
          <div className="text-[12px] text-mist">Explicit fallback reasons</div>
          <div className="num text-[24px] font-semibold mt-0.5">
            {count(s.totalFallbackReasons)}
          </div>
          <div className="text-[12px] text-mist num">
            {data.reasons.length} unique across {s.executionsWithFallbacks}/{s.totalExecutions} SQL queries
          </div>
        </div>

        <div className="rounded-lg border border-steel-2 bg-steel-0 px-4 py-3">
          <div className="text-[12px] text-mist">Operator time split</div>
          <div className="num text-[18px] font-semibold mt-1">
            {s.nativeTimeMs + s.jvmTimeMs > 0 ? (
              <span>
                <span className="text-emerald-600 dark:text-emerald-400">{ms(s.nativeTimeMs)}</span>
                <span className="text-mist mx-1.5">/</span>
                <span>{ms(s.jvmTimeMs)}</span>
              </span>
            ) : (
              "–"
            )}
          </div>
          <div className="text-[12px] text-mist">Native vs JVM cumulative op time</div>
        </div>
      </section>

      {/* Stacked Operator Distribution Bar */}
      <section className="rounded-lg border border-steel-2 bg-steel-0 p-4">
        <div className="flex flex-wrap items-center justify-between gap-2 text-[12.5px] mb-2">
          <span className="font-medium">Physical operator breakdown across all SQL plans</span>
          <div className="flex flex-wrap items-center gap-4 text-[12px] text-mist num">
            <span className="inline-flex items-center gap-1.5">
              <span className="w-2.5 h-2.5 rounded-xs bg-emerald-500" />
              Native Comet ({s.nativeOps})
            </span>
            <span className="inline-flex items-center gap-1.5">
              <span className="w-2.5 h-2.5 rounded-xs bg-amber-500" />
              Columnar↔Row ({s.transitionOps})
            </span>
            <span className="inline-flex items-center gap-1.5">
              <span className="w-2.5 h-2.5 rounded-xs bg-slate-400 dark:bg-slate-600" />
              JVM Fallback ({s.jvmOps})
            </span>
          </div>
        </div>
        <div className="h-3 w-full rounded-full bg-steel-2 overflow-hidden flex">
          {nativeBarPct > 0 && (
            <div
              className="h-full bg-emerald-500"
              style={{ width: `${nativeBarPct}%` }}
              title={`Native Comet: ${s.nativeOps} ops (${nativeBarPct.toFixed(1)}%)`}
            />
          )}
          {transBarPct > 0 && (
            <div
              className="h-full bg-amber-500"
              style={{ width: `${transBarPct}%` }}
              title={`Transitions: ${s.transitionOps} ops (${transBarPct.toFixed(1)}%)`}
            />
          )}
          {jvmBarPct > 0 && (
            <div
              className="h-full bg-slate-400 dark:bg-slate-600"
              style={{ width: `${jvmBarPct}%` }}
              title={`JVM Fallback: ${s.jvmOps} ops (${jvmBarPct.toFixed(1)}%)`}
            />
          )}
        </div>
      </section>

      {/* Explicit Fallback Reasons Leaderboard */}
      {data.reasons.length > 0 && (
        <section className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div>
              <h2 className="text-[16px] font-semibold">Fallback reasons</h2>
              <p className="text-[12.5px] text-mist">
                Grouped from <span className="code text-[12px]">COMET:</span> annotations (expression IDs normalized)
              </p>
            </div>
            <SearchInput
              type="text"
              value={search}
              onCommit={setSearch}
              placeholder="Filter reasons or operators…"
              className="w-56 px-2.5 py-1 text-[12.5px] rounded-md border border-steel-2 bg-steel-0 text-ink placeholder:text-faint"
            />
          </div>

          <div className="flex flex-wrap gap-1.5 text-[12px]">
            <button
              type="button"
              onClick={() => setCatFilter("all")}
              className={`px-2.5 py-1 rounded-full border ${
                catFilter === "all"
                  ? "border-ink bg-steel-2 text-ink font-medium"
                  : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
              }`}
            >
              All ({s.totalFallbackReasons})
            </button>
            {categories.map(([cat, cnt]) => (
              <button
                key={cat}
                type="button"
                onClick={() => setCatFilter((c) => (c === cat ? "all" : cat))}
                className={`px-2.5 py-1 rounded-full border ${
                  catFilter === cat
                    ? "border-ink bg-steel-2 text-ink font-medium"
                    : "border-steel-2 bg-steel-0 text-mist hover:text-ink"
                }`}
              >
                {cat} ({cnt})
              </button>
            ))}
          </div>

          <div className="space-y-2">
            {filteredReasons.map((r) => (
              <div key={r.reason} className="rounded-lg border border-steel-2 bg-steel-0 p-3.5 space-y-2">
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2 min-w-0">
                    <span
                      className={`px-2 py-0.5 rounded text-[11px] font-semibold ${
                        CATEGORY_STYLE[r.category] ?? "bg-steel-2 text-ink"
                      }`}
                    >
                      {r.category}
                    </span>
                    {r.operators.slice(0, 4).map((op) => (
                      <span key={op} className="code text-[11.5px] px-1.5 py-0.5 rounded bg-steel-1 border border-steel-2">
                        {op}
                      </span>
                    ))}
                  </div>
                  <span className="num text-[12.5px] font-semibold text-mist shrink-0">
                    {r.occurrences}× across {r.executions.length} quer{r.executions.length === 1 ? "y" : "ies"}
                  </span>
                </div>

                <p className="code text-[12.5px] leading-relaxed text-ink break-words">{r.reason}</p>

                {r.hint && (
                  <p className="text-[12.5px] text-mist border-l-2 border-cool pl-2.5">{r.hint}</p>
                )}

                <div className="flex flex-wrap items-center gap-1.5 pt-0.5 text-[12px]">
                  <span className="text-mist">Affected SQL:</span>
                  {r.executions.slice(0, 8).map((eid) => (
                    <button
                      key={eid}
                      type="button"
                      onClick={() => onQuery(eid)}
                      className="px-2 py-0.5 rounded bg-[var(--color-tint-cool)] text-cool hover:underline num font-medium"
                    >
                      Query {eid}
                    </button>
                  ))}
                  {r.executions.length > 8 && (
                    <span className="text-mist">+{r.executions.length - 8} more</span>
                  )}
                </div>
              </div>
            ))}
          </div>
        </section>
      )}

      {/* Top JVM Fallback Operators */}
      {data.jvmOperators.length > 0 && (
        <section>
          <h2 className="text-[16px] font-semibold mb-1">Top JVM operators</h2>
          <p className="text-[12.5px] text-mist mb-3">
            Non-Comet physical operators ranked by cumulative operator time and frequency
          </p>
          <div className="overflow-x-auto rounded-lg border border-steel-2 bg-steel-0">
            <table className="grid-table text-[13px] w-full">
              <thead>
                <tr>
                  <th>Operator</th>
                  <th className="r">Count</th>
                  <th className="r">Operator time</th>
                  <th>Associated fallback reason</th>
                  <th className="r">Queries</th>
                </tr>
              </thead>
              <tbody>
                {data.jvmOperators.slice(0, 15).map((op) => (
                  <tr key={op.operator}>
                    <td className="code font-medium">{op.operator}</td>
                    <td className="r num">{count(op.count)}</td>
                    <td className="r num">{op.timeMs > 0 ? ms(op.timeMs) : "–"}</td>
                    <td className="text-mist text-[12px] max-w-md truncate" title={op.topReasons.join("\n")}>
                      {op.topReasons[0] ?? "–"}
                    </td>
                    <td className="r">
                      <div className="inline-flex flex-wrap justify-end gap-1">
                        {op.executions.slice(0, 3).map((eid) => (
                          <button
                            key={eid}
                            type="button"
                            onClick={() => onQuery(eid)}
                            className="text-cool hover:underline num text-[12px]"
                          >
                            #{eid}
                          </button>
                        ))}
                        {op.executions.length > 3 && (
                          <span className="text-mist text-[11.5px]">+{op.executions.length - 3}</span>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {/* Per-Execution Breakdown */}
      {data.executions.length > 0 && (
        <section>
          <h2 className="text-[16px] font-semibold mb-1">SQL executions</h2>
          <p className="text-[12.5px] text-mist mb-3">
            Sorted by fallback count and Columnar↔Row transitions. Click any row to open its DAG.
          </p>
          <div className="overflow-x-auto rounded-lg border border-steel-2 bg-steel-0">
            <table className="grid-table text-[13px] w-full">
              <thead>
                <tr>
                  <th>ID</th>
                  <th>Description</th>
                  <th className="r">Duration</th>
                  <th>Native coverage</th>
                  <th className="r">Transitions</th>
                  <th className="r">Fallbacks</th>
                  <th className="r">Plan</th>
                </tr>
              </thead>
              <tbody>
                {data.executions.slice(0, execLimit).map((ex) => (
                  <tr key={ex.executionId}>
                    <td className="num font-medium">{ex.executionId}</td>
                    <td className="max-w-xs truncate text-mist" title={ex.description}>
                      {ex.description || "–"}
                    </td>
                    <td className="r num">{ex.durationMs != null ? ms(ex.durationMs) : "–"}</td>
                    <td className="min-w-[140px]">
                      <div className="flex items-center gap-2">
                        <div className="flex-1 h-2 rounded-full bg-steel-2 overflow-hidden">
                          <div
                            className="h-full bg-emerald-500"
                            style={{ width: `${Math.min(100, ex.nativePct)}%` }}
                          />
                        </div>
                        <span className="num text-[12px] w-10 text-right">{Math.round(ex.nativePct)}%</span>
                      </div>
                      <div className="text-[11px] text-mist num">
                        {ex.nativeOps} native / {ex.jvmOps} JVM
                      </div>
                    </td>
                    <td className="r num">
                      <span className={ex.transitionOps > 0 ? "text-amber-600 dark:text-amber-400 font-medium" : "text-mist"}>
                        {ex.transitionOps}
                      </span>
                      {ex.transitionTimeMs > 0 && (
                        <div className="text-[11px] text-mist">{ms(ex.transitionTimeMs)}</div>
                      )}
                    </td>
                    <td className="r num">
                      {ex.fallbacks.length > 0 ? (
                        <span className="px-1.5 py-0.5 rounded bg-[var(--color-tint-fail)] text-[var(--color-ink-fail)] font-medium">
                          {ex.fallbacks.length}
                        </span>
                      ) : (
                        <span className="text-mist">0</span>
                      )}
                    </td>
                    <td className="r">
                      <button
                        type="button"
                        onClick={() => onQuery(ex.executionId)}
                        className="text-cool hover:underline text-[12.5px] font-medium"
                      >
                        View DAG →
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {data.executions.length > execLimit && (
            <div className="flex items-center justify-between mt-2.5 text-[12.5px] text-mist">
              <span>Showing {execLimit} of {data.executions.length} SQL executions</span>
              <div className="flex gap-2">
                <button
                  type="button"
                  onClick={() => setExecLimit((n) => n + 100)}
                  className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-ink"
                >
                  Load 100 more
                </button>
                <button
                  type="button"
                  onClick={() => setExecLimit(data.executions.length)}
                  className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-ink"
                >
                  Show all
                </button>
              </div>
            </div>
          )}
        </section>
      )}

      {/* Comet Configuration */}
      {data.configs.length > 0 && (
        <details className="rounded-lg border border-steel-2 bg-steel-0 p-4">
          <summary className="cursor-pointer font-semibold text-[14px] flex items-center justify-between gap-2">
            <span>Comet configuration ({data.configs.length} properties)</span>
            <CopyButton
              text={data.configs.map((c) => `--conf ${c.key}=${c.value}`).join(" \\\n")}
              label="Copy --conf flags"
              copiedLabel="Copied flags"
              className="text-[11.5px]"
            />
          </summary>
          <table className="grid-table text-[12.5px] w-full mt-3">
            <tbody>
              {data.configs.map((c) => (
                <tr key={c.key}>
                  <td className="code text-mist">{c.key}</td>
                  <td className="code break-all">{c.value}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </details>
      )}
    </div>
  );
}
