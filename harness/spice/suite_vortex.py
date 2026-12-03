"""Vortex through Spice Cayenne: what it costs to keep Vortex copies of Iceberg tables, and what they buy.

Iceberg tables in Polaris stay the source of truth (Spark writes them). Spice copies them into
Cayenne, whose data files are Vortex. Measured here at sf1 (the bench job repeats speed at sf10):

  ingest    time to copy all 8 TPC-H tables into Vortex, bytes on disk vs the Iceberg Parquet bytes,
            btrblocks (default) vs zstd compression
  queries   22 TPC-H queries: correctness against Spark, latency vs Spice reading Iceberg directly
  restart   does a restarted pod reuse its Vortex files or re-copy everything
  freshness how long a Spark commit takes to appear (full / append / manual refresh), and whether
            Spark DELETE/UPDATE reach the copy
  catalog   Cayenne as a read-write Vortex table store (CREATE/INSERT/UPDATE/DELETE/MERGE)
  datalake  Cayenne's object-store tier: Vortex files on S3 instead of local disk
  async     whether Cayenne tables can be used by the distributed (async) query path
"""

from __future__ import annotations

import json
import statistics
import time
from pathlib import Path

import requests

from harness import tpch as base_tpch
from harness.common import OUT, CgroupStats, PeakSampler, connect, decimal_loose, log, same_rows, sh, warm
from harness.spice import spice as sp
from harness.spice import tpch as stpch
from harness.spice.steps import Steps

NS = "vx"


def iceberg_bytes(s, ns: str) -> dict:
    out = {}
    for t in sp.TPCH:
        r = s.sql(f"SELECT count(*), sum(file_size_in_bytes), sum(record_count) FROM polaris.{ns}.{t}.files").collect()[0]
        out[t] = {"files": r[0], "bytes": r[1], "rows": r[2]}
    out["total_bytes"] = sum(v["bytes"] for v in out.values() if isinstance(v, dict))
    return out


def mem(name: str) -> dict:
    cg = CgroupStats(name)
    st = cg._read("memory.stat")
    kv = dict(l.split() for l in st.splitlines() if len(l.split()) == 2)
    return {"current_mb": round(cg.mem_current() / 2**20), "anon_mb": round(int(kv.get("anon", 0)) / 2**20),
            "file_mb": round(int(kv.get("file", 0)) / 2**20)}


def ingest(name: str, ns: str, accel: dict, http: int = 8090, flight: int = 50051) -> dict:
    pod = sp.pod(datasets=sp.tpch_datasets(ns, accel))
    b = sp.start_spice(name, pod, flight=flight, http=http, ready_timeout=5400)
    d = sp.SPICE_DIR / name
    vfiles = sp.files(d, "*.vortex")
    return {"ready_s": b["ready_s"], "bytes_on_disk": sp.du(d), "vortex_files": len(vfiles),
            "vortex_bytes": sum(int(x) for x in sh(f"sudo stat -c %s {' '.join(vfiles)} 2>/dev/null", check=False).split()
                                if x.isdigit()) if vfiles else 0,
            "sample_paths": [p.replace(str(d), "") for p in vfiles[:5]], "memory_after_ingest": mem(name),
            "datasets": sp.datasets_status(http)}


def queries(f, name: str, reps: int = 3) -> dict:
    stats = CgroupStats(name)
    res, ok = {}, True
    for q in range(1, 23):
        ref = json.loads((OUT / "ref" / f"tpch_sf1_q{q}.json").read_text())
        xs, cpu, peak = [], [], 0
        r = {}
        try:
            for i in range(reps):
                c0 = stats.cpu_seconds()
                with PeakSampler(stats) as ps:
                    rows, cols, secs, variant = stpch.run(f, q)
                xs.append(secs)
                cpu.append(stats.cpu_seconds() - c0)
                peak = max(peak, ps.peak)
                if i == 0:
                    r["match"] = same_rows(rows, ref["rows"], base_tpch.ordered(q))
                    r["match_loose"] = r["match"] or decimal_loose(rows, ref["rows"], base_tpch.ordered(q))
                    r["match_within_1e-6"] = sp.close_enough(rows, ref["rows"], base_tpch.ordered(q))
                    ok &= r["match_within_1e-6"]
            r.update({"first_s": round(xs[0], 3), "median_s": round(statistics.median(xs[1:] or xs), 3),
                      "cpu_s": round(statistics.median(cpu[1:] or cpu), 2), "peak_mb": round(peak / 2**20)})
        except Exception as e:  # noqa: BLE001
            r = {"error": sp.err(e)}
            ok = False
        res[f"q{q}"] = r
        log(f"  {name} q{q}: {r}")
    tot = sum(v.get("median_s", 0) for v in res.values())
    return {"ok": ok, "total_median_s": round(tot, 2), "queries": res,
            "errors": [k for k, v in res.items() if "error" in v],
            "mismatches_beyond_1e-6": [k for k, v in res.items() if v.get("match_within_1e-6") is False],
            "not_exact": [k for k, v in res.items() if v.get("match") is False]}


def restart(name: str, accel: dict) -> dict:
    """Stop and start the same pod on the same data directory."""
    before = sp.du(sp.SPICE_DIR / name)
    pod = sp.pod(datasets=sp.tpch_datasets("tpch_sf1", accel))
    sh(f"docker stop -t 30 {name}")
    b = sp.start_spice(name, pod, keep_data=True, ready_timeout=3600)
    f = sp.flight()
    c = f.scalar("SELECT count(*) FROM lineitem")
    lg = sp.logs(name, 400)
    return {"ready_s_after_restart": b["ready_s"], "bytes_before": before, "bytes_after": sp.du(sp.SPICE_DIR / name),
            "lineitem_count": c,
            "log_mentions": {k: lg.lower().count(k) for k in ("snapshot", "loaded", "refresh", "reus", "existing")},
            "log_tail": lg[-3000:]}


# --------------------------------------------------------------------------- freshness

FRESH = {
    "f_direct": None,
    "f_full10": sp.cayenne(refresh_check_interval="10s"),
    "f_append10": sp.cayenne(refresh_mode="append", refresh_check_interval="10s"),
    "f_manual": sp.cayenne(),
}


def freshness(s) -> dict:
    T = f"polaris.{NS}.fresh"
    s.sql(f"CREATE NAMESPACE IF NOT EXISTS polaris.{NS}")
    s.sql(f"DROP TABLE IF EXISTS {T}")
    s.sql(f"CREATE TABLE {T} (id BIGINT, ts TIMESTAMP, v STRING) USING iceberg "
          "TBLPROPERTIES ('format-version'='2','write.delete.mode'='merge-on-read','write.update.mode'='merge-on-read')")
    s.sql(f"INSERT INTO {T} SELECT id, current_timestamp() - make_interval(0,0,0,0,1,0,0), 'seed' FROM range(1000)")
    ds = []
    for n, a in FRESH.items():
        extra = {"time_column": "ts", "time_format": "timestamptz"} if n == "f_append10" else {}
        ds.append(sp.iceberg_dataset(n, NS, "fresh", a, **extra))
    pod = sp.pod(datasets=ds)
    sp.start_spice("spice-fresh", pod, flight=50071, http=8091, ready_timeout=600)
    f = sp.flight(50071)
    out = {"spicepod": pod}

    def wait_all(expect_sql, want, timeout=150, manual=False):
        r = {}
        t0 = time.time()
        if manual:
            r["manual_refresh_api"] = sp.refresh("f_manual", 8091)
        pending = set(FRESH)
        while pending and time.time() - t0 < timeout:
            for n in list(pending):
                try:
                    if f.scalar(expect_sql.format(t=n)) == want:
                        r[n] = round(time.time() - t0, 2)
                        pending.discard(n)
                except Exception as e:  # noqa: BLE001
                    r[f"{n}_error"] = sp.err(e)[:200]
            time.sleep(0.5)
        for n in pending:
            r[n] = None
            try:
                r[f"{n}_saw"] = f.scalar(expect_sql.format(t=n))
            except Exception as e:  # noqa: BLE001
                r[f"{n}_saw"] = sp.err(e)[:200]
        return r

    s.sql(f"INSERT INTO {T} SELECT id + 1000, current_timestamp(), 'appended' FROM range(500)")
    out["insert_500_rows"] = wait_all("SELECT count(*) FROM {t}", 1500)
    out["insert_500_rows_manual_after_api"] = wait_all("SELECT count(*) FROM {t}", 1500, timeout=60, manual=True)
    s.sql(f"DELETE FROM {T} WHERE id < 100")
    out["delete_100_rows"] = wait_all("SELECT count(*) FROM {t}", 1400)
    s.sql(f"UPDATE {T} SET v = 'changed' WHERE id >= 100 AND id < 300")
    out["update_200_rows"] = wait_all("SELECT count(*) FROM {t} WHERE v = 'changed'", 200)
    out["final_counts"] = {n: f.try_rows(f"SELECT count(*), count(DISTINCT id) FROM {n}").get("rows") for n in FRESH}
    out["ok"] = True
    f.close()
    sp.stop_container("spice-fresh")
    return out


# --------------------------------------------------------------------------- writes on Vortex copies
# (The read-write Cayenne *catalog* is compiled only into `spicebench` builds; the release image
#  reports "Unknown catalog connector 'cayenne'". Writes are therefore tested on accelerated datasets.)

def accelerated_writes(s) -> dict:
    T = f"polaris.{NS}.wt"
    s.sql(f"CREATE NAMESPACE IF NOT EXISTS polaris.{NS}")
    s.sql(f"DROP TABLE IF EXISTS {T}")
    s.sql(f"CREATE TABLE {T} USING iceberg TBLPROPERTIES ('format-version'='2') AS "
          "SELECT o_orderkey, o_custkey, o_orderstatus, o_totalprice, o_orderdate, o_comment FROM polaris.tpch_sf1.orders")
    pod = sp.pod(datasets=[
        sp.iceberg_dataset("wt_through", NS, "wt", sp.cayenne(refresh_check_interval="10s"), access="read_write"),
        sp.iceberg_dataset("wt_vortex_only", NS, "wt", sp.cayenne(write_mode="acceleration", primary_key="o_orderkey"),
                           access="read_write"),
    ])
    out = {"spicepod": pod}
    sp.start_spice("spice-w", pod, flight=50072, http=8092, ready_timeout=900)
    f = sp.flight(50072)
    sc = lambda: s.sql(f"SELECT count(*) FROM {T}").collect()[0][0]  # noqa: E731

    def op(key, sql, after=None):
        r = f.try_rows(sql)
        if after:
            try:
                r["then"] = after()
            except Exception as e:  # noqa: BLE001
                r["then"] = sp.err(e)
        if key.startswith("write"):
            r.pop("rows", None)
        out[key] = r
        log(f"  writes {key}: {r}")

    # write_through: the write goes to Iceberg; when does the Vortex copy show it?
    op("write_through_insert", "INSERT INTO wt_through VALUES (9000000001, 1, 'O', 1.00, DATE '1999-01-01', 'via spice')",
       lambda: {"spark_count": sc(), "copy_visible_after_s": sp.wait_rows(f, "SELECT count(*) FROM wt_through", 1500001, 60)})
    op("write_through_update", "UPDATE wt_through SET o_comment = 'u' WHERE o_orderkey = 1", lambda: s.sql(f"SELECT o_comment FROM {T} WHERE o_orderkey = 1").collect()[0][0])
    op("write_through_delete", "DELETE FROM wt_through WHERE o_orderkey = 3", lambda: sc())
    # write_mode acceleration: writes land only in the Vortex copy
    op("write_vx_insert", "INSERT INTO wt_vortex_only VALUES (9000000002, 1, 'O', 1.00, DATE '1999-01-01', 'vortex only')")
    op("write_vx_update", "UPDATE wt_vortex_only SET o_comment = 'u' WHERE o_orderkey % 11 = 0")
    op("write_vx_delete", "DELETE FROM wt_vortex_only WHERE o_orderkey % 7 = 0")
    op("write_vx_merge", "MERGE INTO wt_vortex_only t USING (SELECT o_orderkey, o_totalprice FROM wt_through WHERE o_orderkey % 13 = 0) m "
       "ON t.o_orderkey = m.o_orderkey WHEN MATCHED THEN UPDATE SET o_totalprice = m.o_totalprice + 1")
    op("write_vx_bulk_update_1_5m", "UPDATE wt_vortex_only SET o_totalprice = o_totalprice * 1")
    op("vx_agg", "SELECT count(*), sum(CASE WHEN o_comment = 'u' THEN 1 ELSE 0 END), "
       "sum(CASE WHEN o_comment = 'vortex only' THEN 1 ELSE 0 END) FROM wt_vortex_only")
    out["spark_count_after_vortex_only_writes"] = sc()
    out["ok"] = out["write_vx_insert"].get("ok", False)
    f.close()
    sp.stop_container("spice-w")
    return out


# --------------------------------------------------------------------------- datalake tier (Vortex on S3)

def datalake() -> dict:
    # the datalake tier accepts refresh_mode append or changes only
    accel = sp.cayenne(refresh_mode="append", primary_key="o_orderkey", params={
        "cayenne_datalake_location": "s3://raw/cayenne-datalake/orders",
        "cayenne_datalake_s3_auth": "key", "cayenne_datalake_s3_key": "admin", "cayenne_datalake_s3_secret": "password",
        "cayenne_datalake_s3_region": "us-east-1", "cayenne_datalake_s3_endpoint": "http://minio:9000",
        "cayenne_datalake_s3_allow_http": "true", "cayenne_datalake_warm_max_bytes": "1048576",
        "cayenne_datalake_tiering_check_interval_ms": "5000"})
    pod = sp.pod(datasets=[sp.iceberg_dataset("orders", "tpch_sf1", "orders", accel, time_column="o_orderdate",
                                              time_format="date")])
    out = {"spicepod": pod}
    b = sp.start_spice("spice-dl", pod, flight=50073, http=8093, ready_timeout=900)
    out["ready_s"] = b["ready_s"]
    f = sp.flight(50073)
    t0 = time.time()
    objs = []
    while time.time() - t0 < 240:
        objs = s3_list("raw", "cayenne-datalake/")
        if any(o.endswith(".vortex") for o in objs):
            break
        time.sleep(5)
    out["s3_objects_after_s"] = round(time.time() - t0, 1)
    out["s3_objects"] = len(objs)
    out["s3_vortex_objects"] = [o for o in objs if o.endswith(".vortex")][:10]
    out["s3_bytes"] = s3_bytes("raw", "cayenne-datalake/")
    out["local_bytes"] = sp.du(sp.SPICE_DIR / "spice-dl")
    time.sleep(20)
    out["count"] = f.try_rows("SELECT count(*), sum(o_totalprice) FROM orders").get("rows")
    lat = []
    for _ in range(5):
        t1 = time.perf_counter()
        f.table("SELECT o_orderpriority, count(*) FROM orders WHERE o_orderdate >= DATE '1995-01-01' GROUP BY 1")
        lat.append(time.perf_counter() - t1)
    out["agg_query_median_s"] = round(statistics.median(lat), 3)
    out["log_datalake_lines"] = [l for l in sp.logs("spice-dl", 2000).splitlines() if "datalake" in l.lower()][-15:]
    out["ok"] = bool(out["s3_vortex_objects"])
    f.close()
    sp.stop_container("spice-dl")
    return out


def s3_client():
    import boto3

    return boto3.client("s3", endpoint_url="http://localhost:9000", aws_access_key_id="admin",
                        aws_secret_access_key="password", region_name="us-east-1")


def s3_list(bucket, prefix):
    c = s3_client()
    keys, tok = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix, **({"ContinuationToken": tok} if tok else {})}
        r = c.list_objects_v2(**kw)
        keys += [o["Key"] for o in r.get("Contents", [])]
        if not r.get("IsTruncated"):
            return keys
        tok = r["NextContinuationToken"]


def s3_bytes(bucket, prefix):
    c = s3_client()
    return sum(o["Size"] for o in c.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", []))


# --------------------------------------------------------------------------- Vortex as an exchange format with Spark

def interop() -> dict:
    import re
    import subprocess
    import sys

    meta = requests.get("https://repo1.maven.org/maven2/dev/vortex/vortex-spark-3.5_2.12/maven-metadata.xml",
                        timeout=60).text
    ver = (re.findall(r"<release>([^<]+)</release>", meta) or re.findall(r"<version>([^<]+)</version>", meta))[-1]
    sh(f"sudo chmod -R a+rwX {sp.SPICE_DIR}", check=False)
    out_dir = sp.SPICE_DIR / "spice-vxread" / "data" / "orders"
    sh(f"sudo rm -rf {out_dir.parent.parent}", check=False)
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    src = next((p for p in (Path("/tmp/tpch/sf1/orders.parquet"), Path("/tmp/tpch/sf1/orders")) if p.exists()), None)
    import os
    env = {k: v for k, v in os.environ.items() if k not in ("SPARK_CONNECT_MODE_ENABLED", "SPARK_REMOTE")}
    r = subprocess.run([sys.executable, "-m", "harness.spice.vortex_spark", str(sp.SPICE_DIR / "spice"), str(out_dir),
                        str(src), ver], capture_output=True, text=True, timeout=1800, env=env)
    line = next((l for l in r.stdout.splitlines() if l.startswith("RESULT ")), None)
    out = json.loads(line[7:]) if line else {"ok": False, "stdout": r.stdout[-3000:], "stderr": r.stderr[-5000:]}
    if (out.get("spark_writes_vortex_orders") or {}).get("ok"):
        pod = sp.pod(datasets=[{"from": "file:/app/data/orders/", "name": "orders_from_spark",
                                "params": {"file_format": "vortex"}}])
        try:
            sp.start_spice("spice-vxread", pod, flight=50075, http=8098, keep_data=True, ready_timeout=600)
            f = sp.flight(50075)
            out["spice_reads_spark_vortex"] = f.try_rows("SELECT count(*), sum(o_totalprice) FROM orders_from_spark")
            f.close()
        except Exception as e:  # noqa: BLE001
            out["spice_reads_spark_vortex"] = {"ok": False, "error": sp.err(e), "logs": sp.logs("spice-vxread", 60)[-3000:]}
        sp.stop_container("spice-vxread")
    out["ok"] = bool((out.get("spark_reads_cayenne_lineitem") or {}).get("ok"))
    return out


# --------------------------------------------------------------------------- main

def main():
    st = Steps("spice-vortex")
    s = connect(15002)
    warm(s)
    st.run("iceberg_parquet_bytes_sf1", iceberg_bytes, s, "tpch_sf1")

    st.run("ingest_cayenne_btrblocks", ingest, "spice", "tpch_sf1", sp.cayenne())
    f = sp.flight()
    st.run("queries_cayenne", queries, f, "spice")
    st.res["memory_after_queries_cayenne"] = mem("spice")
    st.run("restart_reuses_vortex", restart, "spice", sp.cayenne())
    f.close()
    sp.stop_container("spice")
    st.run("vortex_interop_with_spark", interop)

    st.run("ingest_cayenne_zstd", ingest, "spice-zstd", "tpch_sf1",
           sp.cayenne(params={"cayenne_compression_strategy": "zstd"}), 8094, 50074)
    sp.stop_container("spice-zstd")

    st.run("ingest_direct_no_copy", ingest, "spice-direct", "tpch_sf1", None)
    f = sp.flight()
    st.run("queries_direct_iceberg", queries, f, "spice-direct")
    st.res["memory_after_queries_direct"] = mem("spice-direct")
    f.close()
    sp.stop_container("spice-direct")

    st.run("freshness", freshness, s)
    st.run("writes_on_vortex_copies", accelerated_writes, s)
    st.run("datalake_tier_on_s3", datalake)
    st.save()


if __name__ == "__main__":
    main()
