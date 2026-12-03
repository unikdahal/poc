"""Functional gate: can Spice sit on the existing Polaris + Iceberg + S3 stack at all?

Needs: Spark reference on :15002, TPC-H sf1 in polaris.tpch_sf1, reference results in out/ref/.
Spark is the writer of record (as in production); Spice is checked as reader, as writer, and as a
Flight SQL endpoint.
"""

from __future__ import annotations

import json
import statistics
import threading
import time

from harness import tpch as base_tpch
from harness.common import OUT, connect, log, rows_canon, same_rows, warm, decimal_loose
from harness.spice import spice as sp
from harness.spice import tpch as stpch
from harness.spice.steps import Steps

NS = "gate"


def spark_setup(s) -> dict:
    """Tables Spark writes before Spice starts."""
    s.sql(f"CREATE NAMESPACE IF NOT EXISTS polaris.{NS}")
    made = {}
    src = "SELECT * FROM polaris.tpch_sf1.orders"
    specs = {
        "mor_v2": "'format-version'='2','write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read'",
        "cow_v2": "'format-version'='2','write.delete.mode'='copy-on-write','write.update.mode'='copy-on-write','write.merge.mode'='copy-on-write'",
        "dv_v3": "'format-version'='3','write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read','write.merge.mode'='merge-on-read'",
    }
    for t, props in specs.items():
        s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.{t}")
        try:
            s.sql(f"CREATE TABLE polaris.{NS}.{t} USING iceberg TBLPROPERTIES ({props}) AS {src}")
            s.sql(f"DELETE FROM polaris.{NS}.{t} WHERE o_orderkey % 7 = 0")
            s.sql(f"UPDATE polaris.{NS}.{t} SET o_comment = 'updated-by-spark' WHERE o_orderkey % 11 = 0")
            s.sql(f"""MERGE INTO polaris.{NS}.{t} t
                      USING (SELECT o_orderkey, o_totalprice FROM polaris.tpch_sf1.orders WHERE o_orderkey % 13 = 0) m
                      ON t.o_orderkey = m.o_orderkey
                      WHEN MATCHED THEN UPDATE SET t.o_totalprice = m.o_totalprice + 1""")
            snaps = s.sql(f"SELECT operation, summary['added-delete-files'], summary['added-position-delete-files'],"
                          f" summary['added-dvs'] FROM polaris.{NS}.{t}.snapshots ORDER BY committed_at").collect()
            made[t] = {"ok": True, "snapshots": [list(r) for r in snaps]}
        except Exception as e:  # noqa: BLE001
            made[t] = {"ok": False, "error": sp.err(e)}
    # target of Spice writes
    s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.w")
    s.sql(f"CREATE TABLE polaris.{NS}.w (id BIGINT, v STRING, ts TIMESTAMP, amount DECIMAL(18,2)) USING iceberg "
          "TBLPROPERTIES ('format-version'='2')")
    # visibility tests (catalog path and dataset path)
    for t in ("vis_cat", "vis_ds"):
        s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.{t}")
        s.sql(f"CREATE TABLE polaris.{NS}.{t} (id BIGINT, v STRING) USING iceberg TBLPROPERTIES ('format-version'='2')")
        s.sql(f"INSERT INTO polaris.{NS}.{t} VALUES (1, 'a'), (2, 'b')")
    s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.created_later")
    s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.spice_created")
    s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.spice_ctas")
    # types
    s.sql(f"DROP TABLE IF EXISTS polaris.{NS}.types")
    s.sql(f"""CREATE TABLE polaris.{NS}.types USING iceberg TBLPROPERTIES ('format-version'='2') AS
      SELECT * FROM VALUES
        (1, true, 127Y, 32767S, 2147483647, 9223372036854775807L, CAST(1.5 AS FLOAT), 2.25D,
         CAST(12345678901234567890.1234567890 AS DECIMAL(38,10)), CAST(-1.01 AS DECIMAL(9,2)), 'héllo',
         X'CAFE', DATE'2024-02-29', TIMESTAMP'2024-02-29 23:59:59.123456', TIMESTAMP_NTZ'2024-01-01 00:00:00',
         array(1,2,3), map('k', 1), named_struct('a', 1, 'b', 'x'), array(named_struct('q', 1.5D))),
        (2, NULL, NULL, NULL, NULL, NULL, NULL, CAST('NaN' AS DOUBLE), NULL, NULL, NULL, NULL, NULL, NULL, NULL,
         array(), map(), NULL, NULL)
      AS t(id, b, i8, i16, i32, i64, f32, f64, d38, d9, s, bin, d, ts, tsntz, arr, m, st, arrst)""")
    return made


def make_pod() -> dict:
    datasets = sp.tpch_datasets("tpch_sf1")
    datasets.append(sp.iceberg_dataset("vis_ds", NS, "vis_ds"))
    return sp.pod(
        datasets=datasets,
        catalogs=[
            sp.catalog("polaris", include=["tpch_sf1.*", f"{NS}.*"], access="read_write_create"),
        ],
    )


# --------------------------------------------------------------------------- checks

def discovery(f) -> dict:
    rows = f.rows("SELECT table_catalog, table_schema, table_name FROM information_schema.tables "
                  "WHERE table_catalog IN ('polaris', 'spice') ORDER BY 1, 2, 3")
    by = {}
    for c, sch, t in rows:
        by.setdefault(f"{c}.{sch}", []).append(t)
    out = {"tables": by}
    for cat in ("polaris",):
        try:
            out[f"{cat}_lineitem_count"] = f.scalar(f"SELECT count(*) FROM {cat}.tpch_sf1.lineitem")
        except Exception as e:  # noqa: BLE001
            out[f"{cat}_lineitem_count"] = sp.err(e)
    out["ok"] = out.get("polaris_lineitem_count") == 6001215
    return out


def tpch_correctness(f) -> dict:
    res, ok = {}, True
    for q in range(1, 23):
        ref = json.loads((OUT / "ref" / f"tpch_sf1_q{q}.json").read_text())
        try:
            rows, cols, secs, variant = stpch.run(f, q)
            m = same_rows(rows, ref["rows"], base_tpch.ordered(q))
            loose = m or decimal_loose(rows, ref["rows"], base_tpch.ordered(q))
            close = sp.close_enough(rows, ref["rows"], base_tpch.ordered(q))
            r = {"s": round(secs, 3), "rows": len(rows), "match": m, "match_after_decimal_to_float": loose,
                 "match_within_1e-6": close,
                 "variant": variant, "columns_equal": cols == ref["columns"]}
            if not m:
                r["spice_head"] = rows[:3]
                r["spark_head"] = ref["rows"][:3]
            ok &= close
        except Exception as e:  # noqa: BLE001
            r = {"error": sp.err(e)}
            ok = False
        res[f"q{q}"] = r
        log(f"  q{q}: {r}")
    return {"ok": ok, "queries": res, "fallbacks": stpch.fallbacks(),
            "exact": sum(1 for v in res.values() if v.get("match")),
            "loose": sum(1 for v in res.values() if v.get("match_after_decimal_to_float")),
            "within_1e-6": sum(1 for v in res.values() if v.get("match_within_1e-6")),
            "errors": [k for k, v in res.items() if "error" in v]}


AGG = ("SELECT count(*), sum(o_orderkey), sum(o_totalprice), "
       "sum(CASE WHEN o_comment = 'updated-by-spark' THEN 1 ELSE 0 END) FROM {t}")


def spark_row_level(f, s, made) -> dict:
    out = {}
    for t, info in made.items():
        if not info.get("ok"):
            out[t] = {"spark_setup_failed": info}
            continue
        a = rows_canon(s.sql(AGG.format(t=f"polaris.{NS}.{t}")).collect())
        b = f.try_rows(AGG.format(t=f"polaris.{NS}.{t}"))
        out[t] = {"spark": a, "spice": b.get("rows") or b.get("error"),
                  "match": b["ok"] and decimal_loose(a, b["rows"], True), "spark_snapshots": info["snapshots"]}
    out["ok"] = all(v.get("match") for k, v in out.items() if isinstance(v, dict))
    return out


def spark_count(s, t):
    return s.sql(f"SELECT count(*) FROM polaris.{NS}.{t}").collect()[0][0]


def spice_writes(f, s) -> dict:
    T = f"polaris.{NS}.w"
    out = {}

    def op(key, sql, spark_check=None):
        r = f.try_rows(sql)
        if spark_check:
            try:
                r["spark_sees"] = spark_check()
            except Exception as e:  # noqa: BLE001
                r["spark_sees"] = sp.err(e)
        r.pop("rows", None) if r.get("ok") and key != "spice_count" else None
        out[key] = r
        log(f"  {key}: {r}")
        return r

    op("insert_values", f"INSERT INTO {T} VALUES (1, 'a', TIMESTAMP '2024-01-01 00:00:00', 1.10), "
       "(2, 'b', TIMESTAMP '2024-01-02 00:00:00', 2.20), (3, 'c', TIMESTAMP '2024-01-03 00:00:00', 3.30)",
       lambda: spark_count(s, "w"))
    op("insert_select_100k", f"INSERT INTO {T} SELECT o_orderkey + 1000000000, o_comment, "
       "CAST(o_orderdate AS TIMESTAMP), o_totalprice FROM polaris.tpch_sf1.orders LIMIT 100000",
       lambda: spark_count(s, "w"))
    op("delete_eq", f"DELETE FROM {T} WHERE id = 2", lambda: spark_count(s, "w"))
    op("delete_range", f"DELETE FROM {T} WHERE id > 1000050000", lambda: spark_count(s, "w"))
    op("update", f"UPDATE {T} SET v = 'u' WHERE id = 1",
       lambda: s.sql(f"SELECT v FROM {T} WHERE id = 1").collect()[0][0])
    op("merge", f"MERGE INTO {T} t USING (SELECT 1 AS id, 'm' AS v UNION ALL SELECT 4, 'new') src ON t.id = src.id "
       "WHEN MATCHED THEN UPDATE SET v = src.v WHEN NOT MATCHED THEN INSERT (id, v, ts, amount) "
       "VALUES (src.id, src.v, NULL, NULL)",
       lambda: [list(r) for r in s.sql(f"SELECT id, v FROM {T} WHERE id IN (1, 4) ORDER BY id").collect()])
    op("create_table", f"CREATE TABLE polaris.{NS}.spice_created (a INT, b VARCHAR)",
       lambda: s.sql(f"SHOW TABLES IN polaris.{NS}").collect().__len__())
    op("ctas", f"CREATE TABLE polaris.{NS}.spice_ctas AS SELECT * FROM polaris.tpch_sf1.nation",
       lambda: spark_count(s, "spice_ctas"))
    op("drop_table", f"DROP TABLE polaris.{NS}.spice_created")
    op("spice_count", f"SELECT count(*) FROM {T}")
    out["spark_count_final"] = spark_count(s, "w")
    snaps = s.sql(f"SELECT committed_at, operation, summary FROM {T}.snapshots ORDER BY committed_at").collect()
    out["snapshots_as_spark_sees_them"] = [
        {"op": r[1], "added-data-files": r[2].get("added-data-files"),
         "added-equality-delete-files": r[2].get("added-equality-delete-files"),
         "added-position-delete-files": r[2].get("added-position-delete-files"),
         "engine": r[2].get("engine-name") or r[2].get("app-id")} for r in snaps]
    try:
        files = s.sql(f"SELECT content, count(*) FROM {T}.all_files GROUP BY content ORDER BY content").collect()
        out["file_content_types"] = {str(r[0]): r[1] for r in files}  # 0 data, 1 position deletes, 2 equality
    except Exception as e:  # noqa: BLE001
        out["file_content_types"] = sp.err(e)
    # Spark maintenance over a table Spice wrote to
    try:
        t0 = time.time()
        r = s.sql(f"CALL polaris.system.rewrite_data_files(table => '{NS}.w', options => map('delete-file-threshold','1'))").collect()
        out["spark_compaction"] = {"ok": True, "s": round(time.time() - t0, 1), "result": [list(x) for x in r]}
        out["spice_count_after_compaction"] = f.scalar(f"SELECT count(*) FROM {T}")
        out["spark_count_after_compaction"] = spark_count(s, "w")
    except Exception as e:  # noqa: BLE001
        out["spark_compaction"] = {"ok": False, "error": sp.err(e)}
    out["ok"] = all(out.get(k, {}).get("ok") for k in ("insert_values", "insert_select_100k", "delete_eq"))
    return out


def concurrent_writers(f, s) -> dict:
    """Spark and Spice append to the same table at the same time: optimistic commits must not lose rows."""
    T = f"polaris.{NS}.w"
    before = spark_count(s, "w")
    errors, n = [], 6

    def spice_w(i):
        g = sp.Flight(int(f.uri.rsplit(":", 1)[1]))
        for j in range(n):
            try:
                g.table(f"INSERT INTO {T} VALUES ({5_000_000 + i * 100 + j}, 'spice', NULL, NULL)")
            except Exception as e:  # noqa: BLE001
                errors.append(f"spice: {sp.err(e)[:200]}")
        g.close()

    def spark_w():
        s2 = connect(15002)
        for j in range(n):
            try:
                s2.sql(f"INSERT INTO {T} VALUES ({6_000_000 + j}, 'spark', NULL, NULL)").collect()
            except Exception as e:  # noqa: BLE001
                errors.append(f"spark: {sp.err(e)[:200]}")

    ths = [threading.Thread(target=spice_w, args=(i,)) for i in range(3)] + [threading.Thread(target=spark_w)]
    t0 = time.time()
    [t.start() for t in ths]
    [t.join() for t in ths]
    after = spark_count(s, "w")
    acked = 4 * n - len(errors)
    return {"ok": after - before == acked, "attempted": 4 * n, "acknowledged": acked, "rows_added": after - before,
            "errors": errors[:8], "error_count": len(errors), "wall_s": round(time.time() - t0, 1)}


def visibility(f, s) -> dict:
    out = {}
    # 1. new rows written by Spark
    s.sql(f"INSERT INTO polaris.{NS}.vis_cat VALUES (3, 'c')")
    out["catalog_new_rows_s"] = sp.wait_rows(f, f"SELECT count(*) FROM polaris.{NS}.vis_cat", 3, 120)
    s.sql(f"INSERT INTO polaris.{NS}.vis_ds VALUES (3, 'c')")
    out["dataset_new_rows_s"] = sp.wait_rows(f, "SELECT count(*) FROM vis_ds", 3, 120)
    # 2. column added by Spark
    s.sql(f"ALTER TABLE polaris.{NS}.vis_cat ADD COLUMN c2 INT")
    s.sql(f"INSERT INTO polaris.{NS}.vis_cat VALUES (4, 'd', 42)")
    out["catalog_new_column_s"] = sp.wait_rows(f, f"SELECT max(c2) FROM polaris.{NS}.vis_cat", 42, 120)
    s.sql(f"ALTER TABLE polaris.{NS}.vis_ds ADD COLUMN c2 INT")
    s.sql(f"INSERT INTO polaris.{NS}.vis_ds VALUES (4, 'd', 42)")
    out["dataset_new_column_s"] = sp.wait_rows(f, "SELECT max(c2) FROM vis_ds", 42, 120)
    out["dataset_after_column_add_count"] = f.try_rows("SELECT count(*) FROM vis_ds")
    # 3. a table Spark creates after Spice started
    s.sql(f"CREATE TABLE polaris.{NS}.created_later (id BIGINT) USING iceberg")
    s.sql(f"INSERT INTO polaris.{NS}.created_later VALUES (7)")
    out["catalog_new_table_s"] = sp.wait_rows(f, f"SELECT max(id) FROM polaris.{NS}.created_later", 7, 120)
    # 4. a table Spark drops
    s.sql(f"DROP TABLE polaris.{NS}.vis_cat")
    out["catalog_dropped_table_query"] = f.try_rows(f"SELECT count(*) FROM polaris.{NS}.vis_cat")
    out["ok"] = all(out[k] is not None for k in ("catalog_new_rows_s", "catalog_new_column_s", "catalog_new_table_s"))
    return out


def tnorm(v):
    """Engine-neutral form for nested values: structs as dicts, maps as dicts, binary as hex."""
    if hasattr(v, "asDict"):
        return {k: tnorm(x) for k, x in v.asDict(recursive=False).items()}
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, dict):
        return {str(k): tnorm(x) for k, x in v.items()} if v else []
    if isinstance(v, list) and v and all(isinstance(x, (list, tuple)) and len(x) == 2 for x in v) and \
            all(isinstance(x[0], str) for x in v):
        return {k: tnorm(x) for k, x in v}
    if isinstance(v, (list, tuple)):
        return [tnorm(x) for x in v]
    return sp.norm(v)


def types(f, s) -> dict:
    a = [[tnorm(x) for x in r] for r in s.sql(f"SELECT * FROM polaris.{NS}.types ORDER BY id").collect()]
    b = f.try_rows(f"SELECT * FROM polaris.{NS}.types ORDER BY id")
    if b["ok"]:
        b["rows"] = [[tnorm(x) for x in r] for r in b["rows"]]
    if not b["ok"]:
        return {"ok": False, "error": b["error"]}
    cols = [c.name for c in s.table(f"polaris.{NS}.types").schema.fields]
    diffs = {}
    for i, c in enumerate(cols):
        for ra, rb in zip(a, b["rows"]):
            if not decimal_loose([[ra[i]]], [[rb[i]]], True):
                diffs.setdefault(c, []).append({"spark": ra[i], "spice": rb[i]})
    return {"ok": not diffs, "column_diffs": diffs, "spice_arrow_types": dict(zip(b["names"], b["types"]))}


def flight_probes(f) -> dict:
    out = {}
    conn = f.conn
    try:
        out["vendor"] = {k: str(v) for k, v in conn.adbc_get_info().items()}
    except Exception as e:  # noqa: BLE001
        out["vendor"] = sp.err(e)
    try:
        objs = conn.adbc_get_objects(depth="tables", catalog_filter="polaris").read_all().to_pylist()
        out["get_objects_polaris"] = {c["catalog_name"]: {s["db_schema_name"]: len(s["db_schema_tables"] or [])
                                                          for s in (c["catalog_db_schemas"] or [])} for c in objs}
    except Exception as e:  # noqa: BLE001
        out["get_objects_polaris"] = sp.err(e)
    try:
        out["get_table_schema"] = str(conn.adbc_get_table_schema("lineitem", db_schema_filter="public",
                                                                 catalog_filter="spice"))[:600]
    except Exception as e:  # noqa: BLE001
        out["get_table_schema"] = sp.err(e)
    try:
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM lineitem WHERE l_orderkey < $1", parameters=(1000,))
        out["prepared_param"] = cur.fetchall()
        cur.close()
    except Exception as e:  # noqa: BLE001
        out["prepared_param"] = sp.err(e)
    try:
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM lineitem WHERE l_orderkey < ?", parameters=(1000,))
        out["prepared_param_qmark"] = cur.fetchall()
        cur.close()
    except Exception as e:  # noqa: BLE001
        out["prepared_param_qmark"] = sp.err(e)
    # large result streaming
    t0 = time.perf_counter()
    cur = conn.cursor()
    cur.execute("SELECT * FROM lineitem")
    n = 0
    reader = cur.fetch_record_batch()
    for b in reader:
        n += b.num_rows
    cur.close()
    secs = time.perf_counter() - t0
    out["stream_lineitem"] = {"rows": n, "s": round(secs, 2), "rows_per_s": round(n / secs)}
    out["ok"] = n == 6001215
    return out


def dialect(f, s) -> dict:
    from harness.compat_queries import Q
    from harness.suite_sql import run as spark_run

    s.conf.set("spark.sql.ansi.enabled", "false")
    res, counts = [], {}
    for qid, cat, sql in Q:
        a = spark_run(s, sql)
        b = f.try_rows(sql)
        if not b["ok"]:
            v = "both_error" if not a["ok"] else "spice_error"
        elif not a["ok"]:
            v = "spark_error"
        elif same_rows(a["rows"], b["rows"], True):
            v = "match"
        elif decimal_loose(a["rows"], b["rows"], True):
            v = "value_repr_differs"
        else:
            v = "mismatch"
        counts[v] = counts.get(v, 0) + 1
        cats = counts.setdefault("by_category", {}).setdefault(cat, {})
        cats[v] = cats.get(v, 0) + 1
        res.append({"id": qid, "category": cat, "verdict": v, "sql": sql,
                    "spark": a.get("rows", a.get("error")), "spice": b.get("rows", b.get("error"))})
    (OUT / "spice-dialect-detail.json").write_text(json.dumps(res, indent=1, default=str))
    return {"ok": True, "counts": counts, "total": len(Q)}


def overhead(f) -> dict:
    def lat(sql, n):
        xs = []
        for _ in range(n):
            t0 = time.perf_counter()
            f.table(sql)
            xs.append((time.perf_counter() - t0) * 1000)
        xs.sort()
        return {"n": n, "p50_ms": round(statistics.median(xs), 2), "p95_ms": round(xs[int(n * .95) - 1], 2),
                "max_ms": round(xs[-1], 2)}

    out = {"select_1": lat("SELECT 1", 200)}
    out["point_lookup_orders"] = lat("SELECT * FROM orders WHERE o_orderkey = 4000001", 30)
    out["count_lineitem"] = lat("SELECT count(*) FROM lineitem", 20)
    out["catalog_point_lookup"] = lat("SELECT * FROM polaris.tpch_sf1.orders WHERE o_orderkey = 4000001", 30)
    return out


def main():
    st = Steps("spice-gate")
    s = connect(15002)
    warm(s)
    made = st.run("spark_setup", lambda: {"tables": spark_setup(s)}).get("tables", {})
    pod = make_pod()
    boot = st.run("boot", sp.start_spice, "spice", pod, ready_timeout=900)
    st.res["boot"]["spicepod"] = pod
    st.res["boot"]["datasets"] = sp.datasets_status()
    if not boot.get("ok"):
        st.res["boot"]["logs"] = sp.logs("spice", 300)
        st.save()
    f = sp.flight(50051)
    st.run("discovery", discovery, f)
    st.run("tpch_sf1_correctness", tpch_correctness, f)
    st.run("spark_row_level_changes_read_by_spice", spark_row_level, f, s, made)
    st.run("spice_writes_iceberg", spice_writes, f, s)
    st.run("concurrent_spark_and_spice_writers", concurrent_writers, f, s)
    st.run("visibility_while_running", visibility, f, s)
    st.run("types", types, f, s)
    st.run("flight_sql_probes", flight_probes, f)
    st.run("dialect_corpus", dialect, f, s)
    st.run("overhead", overhead, f)
    st.res["spice_log_tail"] = sp.logs("spice", 150)[-12000:]
    st.save()


if __name__ == "__main__":
    main()
