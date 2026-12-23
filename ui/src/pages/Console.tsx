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
import { CopyButton, ErrorNote } from "../components/ui";

const EXAMPLES: { label: string; sql: string }[] = [
  {
    label: "Slowest SQL queries in last 24h",
    sql: `SELECT app_id, execution_id, duration_ms, tables_read, tables_written
FROM sql_executions
WHERE duration_ms IS NOT NULL
ORDER BY duration_ms DESC
LIMIT 25`,
  },
  {
    label: "Slowest stages across all engines",
    sql: `SELECT app_id, stage_id, name,
       completion_time_ms - first_task_launched_time_ms AS duration_ms,
       disk_bytes_spilled
FROM stages
WHERE completion_time_ms IS NOT NULL
ORDER BY duration_ms DESC
LIMIT 20`,
  },
  {
    label: "Disk spill by engine",
    sql: `SELECT app_id, ROUND(SUM(disk_bytes_spilled) / 1048576.0, 1) AS spill_mib, COUNT(*) AS stages
FROM stages
GROUP BY app_id
ORDER BY spill_mib DESC
LIMIT 25`,
  },
  {
    label: "Task skew (p50 vs p99 vs max)",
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
    label: "Executors lost / OOM reasons",
    sql: `SELECT app_id, executor_id, remove_reason
FROM executors
WHERE remove_reason IS NOT NULL AND remove_reason <> ''
LIMIT 50`,
  },
  {
    label: "Queries that wrote a table",
    sql: `SELECT app_id, execution_id, tables_written, duration_ms
FROM sql_executions
WHERE array_length(tables_written) > 0
ORDER BY duration_ms DESC
LIMIT 25`,
  },
];

const highlight = HighlightStyle.define([
  { tag: tags.keyword, color: "var(--sql-kw)", fontWeight: "600" },
  { tag: [tags.string, tags.special(tags.string)], color: "var(--sql-str)" },
  { tag: tags.number, color: "var(--sql-num)" },
  { tag: tags.comment, color: "var(--sql-com)", fontStyle: "italic" },
  { tag: [tags.operator, tags.punctuation], color: "var(--color-mist)" },
]);

const theme = EditorView.theme(
  {
    "&": { backgroundColor: "var(--color-steel-0)", color: "var(--color-ink)", fontSize: "13px" },
    ".cm-content": { fontFamily: "var(--font-mono)", padding: "14px 4px", caretColor: "var(--color-cool)" },
    ".cm-gutters": { display: "none" },
    ".cm-activeLine": { backgroundColor: "color-mix(in srgb, var(--color-cool) 6%, transparent)" },
    ".cm-selectionBackground, &.cm-focused .cm-selectionBackground": { backgroundColor: "var(--color-select) !important" },
    ".cm-tooltip": { backgroundColor: "var(--color-steel-0)", color: "var(--color-ink)", border: "1px solid var(--color-steel-3)" },
    ".cm-tooltip-autocomplete ul li[aria-selected]": { backgroundColor: "var(--color-tint-cool)", color: "var(--color-ink)" },
  },
);

type Result = Awaited<ReturnType<typeof api.sql>>;

function downloadCsv(result: Result) {
  const esc = (v: unknown) => {
    const s = v == null ? "" : typeof v === "object" ? JSON.stringify(v) : String(v);
    return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  };
  const header = result.columns.map((c) => esc(c.name)).join(",");
  const lines = result.rows.map((r) => result.columns.map((c) => esc(r[c.name])).join(","));
  const blob = new Blob([[header, ...lines].join("\n")], { type: "text/csv;charset=utf-8" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `ember-query-${Date.now()}.csv`;
  a.click();
  URL.revokeObjectURL(url);
}

export function ConsolePage() {
  const host = useRef<HTMLDivElement>(null);
  const view = useRef<EditorView | null>(null);
  const schema = useLoad(api.sqlSchema, []);
  const [result, setResult] = useState<Result | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [running, setRunning] = useState(false);
  const [sqlText, setSqlText] = useState(EXAMPLES[0].sql);
  const run = useRef<() => void>(() => {});

  run.current = async () => {
    const q = view.current?.state.doc.toString().trim();
    if (!q) return;
    setSqlText(q);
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
    setSqlText(s);
    const v = view.current;
    if (v) v.dispatch({ changes: { from: 0, to: v.state.doc.length, insert: s } });
  };

  return (
    <div className="max-w-[1440px] mx-auto pb-12">
      <header className="mb-5">
        <h1 className="text-[26px] font-semibold tracking-tight leading-tight">Warehouse SQL Console</h1>
        <p className="text-mist text-[13px] mt-0.5 max-w-[84ch]">
          Query Ember's Parquet telemetry warehouse directly with DataFusion. Filter by <span className="code">date</span>, <span className="code">app_id</span>, and{" "}
          <span className="code">attempt</span> for instant cross-engine analytics.
        </p>
      </header>

      <div className="grid lg:grid-cols-[minmax(0,1fr)_280px] gap-6 items-start">
        <div className="min-w-0">
          <div className="card overflow-hidden">
            <div ref={host} className="min-h-[190px]" />
            <div className="px-4 py-2.5 border-t border-steel-2 bg-steel-1 flex flex-wrap items-center gap-3">
              <button
                onClick={() => run.current()}
                disabled={running}
                className="px-4 py-1.5 rounded-lg bg-ink text-steel-0 text-[13px] font-medium hover:opacity-90 disabled:opacity-50"
              >
                {running ? "Running…" : "▶ Run query"}
              </button>
              <span className="text-mist text-[12px]">
                <kbd className="px-1.5 py-0.5 rounded bg-steel-0 border border-steel-2 text-[11px]">⌘</kbd>+
                <kbd className="px-1.5 py-0.5 rounded bg-steel-0 border border-steel-2 text-[11px]">↵</kbd> to run
              </span>
              <CopyButton text={view.current?.state.doc.toString() ?? sqlText} label="Copy SQL" copiedLabel="Copied" />
              {result && (
                <div className="ml-auto flex items-center gap-3 text-[12.5px]">
                  <span className="text-mist num">
                    <strong className="text-ink font-medium">{result.rowCount.toLocaleString()}</strong> rows
                    {result.truncated ? " (capped at 1,000)" : ""} · {result.elapsedMs} ms
                  </span>
                  <button
                    type="button"
                    onClick={() => downloadCsv(result)}
                    className="px-2.5 py-1 rounded-md border border-steel-2 bg-steel-0 hover:border-cool text-ink text-[12px] font-medium"
                  >
                    Export CSV ↓
                  </button>
                </div>
              )}
            </div>
          </div>

          {error && <div className="mt-4"><ErrorNote error={error} /></div>}

          {result && (
            <div className="card mt-5 overflow-auto max-h-[60vh]">
              <table className="grid-table text-[12.5px]">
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
                          <td
                            key={c.name}
                            className={`${num ? "r num" : ""} max-w-[420px] truncate`}
                            title={v == null ? "" : String(typeof v === "object" ? JSON.stringify(v) : v)}
                          >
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

        <aside className="space-y-4 text-[13px]">
          <section className="card p-4">
            <h2 className="font-semibold text-[13.5px] mb-2">Starter Queries</h2>
            <ul className="space-y-1.5">
              {EXAMPLES.map((e) => (
                <li key={e.label}>
                  <button
                    className="w-full text-left px-2.5 py-1.5 rounded-md bg-steel-1/70 hover:bg-steel-1 border border-transparent hover:border-steel-2 text-[12.5px] text-ink transition-colors"
                    onClick={() => setDoc(e.sql)}
                  >
                    {e.label}
                  </button>
                </li>
              ))}
            </ul>
          </section>

          <section className="card p-4">
            <h2 className="font-semibold text-[13.5px] mb-2">Warehouse Schema</h2>
            {schema.error && <p className="text-mist text-[12px]">{schema.error}</p>}
            {(schema.data ?? []).length === 0 && !schema.loading && <p className="text-mist text-[12px]">No indexed runs yet.</p>}
            <div className="space-y-1.5">
              {(schema.data ?? []).map((t) => (
                <details key={t.table} className="rounded-md border border-steel-2/80 bg-steel-1/50 px-2.5 py-1.5">
                  <summary className="cursor-pointer code text-[12px] font-medium">{t.table}</summary>
                  <ul className="pt-1.5 space-y-0.5 text-[11.5px] text-mist">
                    {t.columns.map((c) => (
                      <li key={c.name} className="flex justify-between gap-2">
                        <span className="code text-ink/85">{c.name}</span>
                        <span className="truncate">{c.type.replace(/List\(.*\)/, "list")}</span>
                      </li>
                    ))}
                  </ul>
                </details>
              ))}
            </div>
          </section>
        </aside>
      </div>
    </div>
  );
}
