import { SearchInput } from "../components/SearchInput";
import { useMemo, useState } from "react";
import { api, appBase } from "../api";
import { count, heat, ms, usd, when } from "../format";
import { useLoad } from "../hooks";
import { navigate } from "../router";
import { Empty, ErrorNote, Link, Loading, SeverityMark, Stat } from "../components/ui";

type TableSort = "reads" | "writes" | "name";

export function TablesPage({ path }: { path: string }) {
  const name = decodeURIComponent(path.split("/")[2] ?? "");
  const list = useLoad(api.tables, []);
  const [filter, setFilter] = useState("");
  const [sort, setSort] = useState<TableSort>("reads");
  const [limit, setLimit] = useState(150);

  const allTables = list.data ?? [];
  const totals = useMemo(() => {
    let reads = 0;
    let writes = 0;
    for (const t of allTables) {
      reads += t.readRuns;
      writes += t.writeRuns;
    }
    return { reads, writes };
  }, [allTables]);

  const rows = useMemo(() => {
    const q = filter.trim().toLowerCase();
    const matched = q ? allTables.filter((t) => t.table.toLowerCase().includes(q)) : [...allTables];
    matched.sort((a, b) => {
      if (sort === "reads") return b.readRuns - a.readRuns || b.writeRuns - a.writeRuns;
      if (sort === "writes") return b.writeRuns - a.writeRuns || b.readRuns - a.readRuns;
      return a.table.localeCompare(b.table);
    });
    return matched;
  }, [allTables, filter, sort]);

  if (name) return <TableRuns name={name} />;

  return (
    <div className="max-w-[1240px] mx-auto pb-12">
      <header className="flex flex-wrap items-end justify-between gap-4 mb-5">
        <div>
          <h1 className="text-[26px] font-semibold tracking-tight leading-tight">Tables & Lineage</h1>
          <p className="text-mist text-[13px] mt-0.5 max-w-[74ch]">
            Every Iceberg, Delta, Hive, or Parquet table read or written across SQL plans. Click a table to inspect every engine and query that touched it.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <SearchInput
            aria-label="Filter tables"
            value={filter}
            onCommit={(text) => {
              setFilter(text);
              setLimit(150);
            }}
            placeholder="Filter catalog.db.table…"
            className="w-72 h-9 bg-steel-0 border border-steel-3 rounded-lg px-3 text-[13px] placeholder:text-mist/70"
          />
          <select
            aria-label="Sort tables"
            value={sort}
            onChange={(e) => setSort(e.target.value as TableSort)}
            className="h-9 bg-steel-0 border border-steel-3 rounded-lg px-2.5 text-[12.5px]"
          >
            <option value="reads">Most read</option>
            <option value="writes">Most written</option>
            <option value="name">Name A–Z</option>
          </select>
        </div>
      </header>

      <section className="grid grid-cols-3 gap-3 mb-5">
        <Stat label="Tracked tables" value={count(allTables.length)} sub="discovered from physical plans" />
        <Stat label="Total table reads" value={count(totals.reads)} sub="SQL executions scanning tables" />
        <Stat label="Total table writes" value={count(totals.writes)} sub="INSERT / MERGE / CTAS writes" />
      </section>

      {list.error && <ErrorNote error={list.error} />}
      {!list.data ? (
        <Loading what="tables" />
      ) : rows.length === 0 ? (
        <Empty title="No tables match">Tables appear when analysed engines contain SQL scans or writes.</Empty>
      ) : (
        <div className="card overflow-x-auto">
          <table className="grid-table">
            <thead>
              <tr>
                <th>Table</th>
                <th className="r">Reads</th>
                <th className="r">Writes</th>
              </tr>
            </thead>
            <tbody>
              {rows.slice(0, limit).map((t) => (
                <tr key={t.table} className="cursor-pointer" onClick={() => navigate(`/tables/${encodeURIComponent(t.table)}`)}>
                  <td className="code text-[12.5px] font-medium break-all">{t.table}</td>
                  <td className="r num">
                    {t.readRuns > 0 ? (
                      <span className="px-2 py-0.5 rounded-full bg-steel-1 border border-steel-2 text-[11.5px] text-ink">
                        {count(t.readRuns)} reads
                      </span>
                    ) : (
                      <span className="text-mist">—</span>
                    )}
                  </td>
                  <td className="r num">
                    {t.writeRuns > 0 ? (
                      <span className="px-2 py-0.5 rounded-full bg-[var(--color-tint-heat)] border border-[var(--color-line-heat)] text-[var(--color-heat-3)] text-[11.5px] font-medium">
                        {count(t.writeRuns)} writes
                      </span>
                    ) : (
                      <span className="text-mist">—</span>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
          {rows.length > limit && (
            <div className="px-4 py-3 border-t border-steel-2 bg-steel-1 flex items-center justify-between text-[12.5px]">
              <span className="text-mist num">Showing {limit} of {count(rows.length)} tables</span>
              <button type="button" onClick={() => setLimit((n) => n + 150)} className="px-3 py-1 rounded-md border border-steel-2 bg-steel-0 text-ink hover:border-cool">
                Load 150 more
              </button>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function TableRuns({ name }: { name: string }) {
  const r = useLoad(() => api.tableRuns(name), [name]);
  return (
    <div className="max-w-[1240px] mx-auto pb-12">
      <div className="text-mist text-[12.5px] mb-1">
        <Link to="/tables" className="hover:text-ink">
          Tables
        </Link>{" "}
        /
      </div>
      <h1 className="text-[22px] font-semibold mb-5 code break-all">{name}</h1>
      {r.error && <ErrorNote error={r.error} />}
      {!r.data ? (
        <Loading what="runs" />
      ) : (
        <div className="card overflow-x-auto">
          <table className="grid-table">
            <thead>
              <tr>
                <th aria-label="Severity" className="w-8" />
                <th>Engine</th>
                <th>Mode</th>
                <th>Started</th>
                <th className="r">Duration</th>
                <th className="r">Est. cost</th>
              </tr>
            </thead>
            <tbody>
              {r.data.runs.map((x) => {
                const modes = [...new Set(x.uses.map((u) => u.mode))];
                return (
                  <tr key={x.appId + x.attemptId} className="cursor-pointer" onClick={() => navigate(`/history/${appBase(x.appId, x.attemptId || null)}/overview/`)}>
                    <td>
                      <SeverityMark severity={x.severity} />
                    </td>
                    <td>
                      <div className="font-medium">{x.name}</div>
                      <div className="code text-[11.5px] text-mist">{x.appId}</div>
                    </td>
                    <td>
                      <div className="flex flex-wrap gap-1">
                        {modes.map((m) => (
                          <span
                            key={m}
                            className={`px-2 py-0.5 rounded-full text-[11px] font-medium ${
                              m === "write"
                                ? "bg-[var(--color-tint-heat)] text-[var(--color-heat-3)]"
                                : "bg-steel-1 border border-steel-2 text-mist"
                            }`}
                          >
                            {m}
                          </span>
                        ))}
                      </div>
                    </td>
                    <td className="num text-mist text-[12.5px]">{when(x.startTime)}</td>
                    <td className="r num font-medium">{ms(x.durationMs)}</td>
                    <td className="r num">{usd(x.costUsd)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
