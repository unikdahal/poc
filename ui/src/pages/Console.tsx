import { useEffect, useRef, useState } from "react";
import { EditorState } from "@codemirror/state";
import { EditorView, keymap, placeholder } from "@codemirror/view";
import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { sql, SQLDialect } from "@codemirror/lang-sql";
import { autocompletion } from "@codemirror/autocomplete";
import { HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { tags } from "@lezer/highlight";
import { api } from "../api";
import { useLoad } from "../hooks";
import { ErrorNote } from "../components/ui";

const EXAMPLES: { label: string; sql: string }[] = [
  {
    label: "Slowest stages across all runs",
    sql: `SELECT app_id, stage_id, name,
       completion_time_ms - first_task_launched_time_ms AS duration_ms,
       disk_bytes_spilled
FROM stages
WHERE completion_time_ms IS NOT NULL
ORDER BY duration_ms DESC
LIMIT 20`,
  },
  {
    label: "Spill by run",
    sql: `SELECT app_id, SUM(disk_bytes_spilled) / 1048576 AS spill_mib, COUNT(*) AS stages
FROM stages
GROUP BY app_id
ORDER BY spill_mib DESC`,
  },
  {
    label: "Task duration percentiles per stage",
    sql: `SELECT app_id, stage_id,
       approx_percentile_cont(duration_ms, 0.5) AS p50,
       approx_percentile_cont(duration_ms, 0.99) AS p99,
       MAX(duration_ms) AS max_ms
FROM tasks
WHERE status = 'SUCCESS'
GROUP BY app_id, stage_id
ORDER BY max_ms DESC
LIMIT 25`,
  },
  {
    label: "Executors lost and why",
    sql: `SELECT app_id, executor_id, remove_reason
FROM executors
WHERE remove_reason IS NOT NULL AND remove_reason <> ''`,
  },
  {
    label: "Queries that wrote a table",
    sql: `SELECT app_id, execution_id, tables_written, duration_ms
FROM sql_executions
WHERE array_length(tables_written) > 0`,
  },
];

const highlight = HighlightStyle.define([
  { tag: tags.keyword, color: "#ea7426" },
  { tag: [tags.string, tags.special(tags.string)], color: "#ffd486" },
  { tag: tags.number, color: "#79a8d9" },
  { tag: tags.comment, color: "#8592a6", fontStyle: "italic" },
  { tag: [tags.operator, tags.punctuation], color: "#8592a6" },
]);

const theme = EditorView.theme(
  {
    "&": { backgroundColor: "#18202c", color: "#d5dde8" },
    ".cm-content": { fontFamily: "var(--font-mono)", padding: "12px 0", caretColor: "#ffd486" },
    ".cm-gutters": { display: "none" },
    ".cm-activeLine": { backgroundColor: "transparent" },
    ".cm-selectionBackground, &.cm-focused .cm-selectionBackground": { backgroundColor: "#33405a !important" },
    ".cm-tooltip": { backgroundColor: "#232d3c", border: "1px solid #33405a" },
    ".cm-tooltip-autocomplete ul li[aria-selected]": { backgroundColor: "#33405a", color: "#d5dde8" },
  },
  { dark: true },
);

type Result = Awaited<ReturnType<typeof api.sql>>;

export function ConsolePage() {
  const host = useRef<HTMLDivElement>(null);
  const view = useRef<EditorView | null>(null);
  const schema = useLoad(api.sqlSchema, []);
  const [result, setResult] = useState<Result | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [running, setRunning] = useState(false);
  const run = useRef<() => void>(() => {});

  run.current = async () => {
    const q = view.current?.state.doc.toString().trim();
    if (!q) return;
    setRunning(true);
    setError(null);
    try {
      setResult(await api.sql(q, 1000));
    } catch (e) {
      setError(String((e as Error).message));
      setResult(null);
    } finally {
      setRunning(false);
    }
  };

  useEffect(() => {
    if (!host.current || schema.loading) return;
    const sch: Record<string, string[]> = {};
    for (const t of schema.data ?? []) sch[t.table] = t.columns.map((c) => c.name);
    const v = new EditorView({
      parent: host.current,
      state: EditorState.create({
        doc: view.current?.state.doc.toString() ?? EXAMPLES[0].sql,
        extensions: [
          history(),
          keymap.of([{ key: "Mod-Enter", run: () => (run.current(), true) }, ...defaultKeymap, ...historyKeymap]),
          sql({ dialect: SQLDialect.define({}), schema: sch, upperCaseKeywords: true }),
          autocompletion(),
          syntaxHighlighting(highlight),
          theme,
          placeholder("SELECT … FROM tasks"),
          EditorView.lineWrapping,
        ],
      }),
    });
    view.current?.destroy();
    view.current = v;
    return () => v.destroy();
  }, [schema.loading, schema.data]);

  const setDoc = (s: string) => {
    const v = view.current;
    if (v) v.dispatch({ changes: { from: 0, to: v.state.doc.length, insert: s } });
  };

  return (
    <div className="max-w-[1400px]">
      <h1 className="text-[28px] font-semibold tracking-tight mb-1">Query</h1>
      <p className="text-mist mb-5 max-w-[80ch]">
        Read-only SQL over every analysed run. Each table has <span className="code">date</span>, <span className="code">app_id</span> and{" "}
        <span className="code">attempt</span> columns for filtering.
      </p>
      <div className="grid grid-cols-[minmax(0,1fr)_260px] gap-6">
        <div>
          <div ref={host} className="border border-steel-2 rounded-md overflow-hidden min-h-[180px]" />
          <div className="flex items-center gap-4 mt-3">
            <button onClick={() => run.current()} disabled={running} className="px-4 py-1.5 rounded-md bg-heat-3 text-steel-0 font-medium disabled:opacity-50">
              {running ? "Running…" : "Run query"}
            </button>
            <span className="text-mist text-[13px]">Ctrl+Enter also runs it.</span>
            {result && (
              <span className="text-mist text-[13px] num ml-auto">
                {result.rowCount.toLocaleString()} rows{result.truncated ? " (first 1,000)" : ""} in {result.elapsedMs} ms
              </span>
            )}
          </div>
          {error && <ErrorNote error={error} />}
          {result && (
            <div className="mt-5 overflow-auto max-h-[60vh] border border-steel-2 rounded-md">
              <table className="grid-table text-[13px]">
                <thead>
                  <tr>
                    {result.columns.map((c) => (
                      <th key={c.name} title={c.type}>
                        {c.name}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {result.rows.map((r, i) => (
                    <tr key={i}>
                      {result.columns.map((c) => {
                        const v = r[c.name];
                        const num = typeof v === "number";
                        return (
                          <td key={c.name} className={`${num ? "r num" : ""} max-w-[420px] truncate`} title={v == null ? "" : String(typeof v === "object" ? JSON.stringify(v) : v)}>
                            {v == null ? <span className="text-mist">null</span> : typeof v === "object" ? JSON.stringify(v) : String(v)}
                          </td>
                        );
                      })}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
        <aside className="text-[13px] space-y-6">
          <section>
            <h2 className="font-medium mb-2">Examples</h2>
            <ul className="space-y-1">
              {EXAMPLES.map((e) => (
                <li key={e.label}>
                  <button className="text-left text-cool hover:underline" onClick={() => setDoc(e.sql)}>
                    {e.label}
                  </button>
                </li>
              ))}
            </ul>
          </section>
          <section>
            <h2 className="font-medium mb-2">Tables</h2>
            {schema.error && <p className="text-mist">{schema.error}</p>}
            {(schema.data ?? []).length === 0 && !schema.loading && <p className="text-mist">No runs analysed yet.</p>}
            {(schema.data ?? []).map((t) => (
              <details key={t.table} className="mb-1">
                <summary className="cursor-pointer code">{t.table}</summary>
                <ul className="pl-4 py-1 text-mist">
                  {t.columns.map((c) => (
                    <li key={c.name} className="flex justify-between gap-2">
                      <span className="code text-ink/80">{c.name}</span>
                      <span className="truncate">{c.type.replace(/List\(.*\)/, "list")}</span>
                    </li>
                  ))}
                </ul>
              </details>
            ))}
          </section>
        </aside>
      </div>
    </div>
  );
}
