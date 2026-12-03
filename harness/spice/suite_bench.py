"""TPC-H-derived benchmark on one runner: Spice over Vortex (Cayenne), Spice over Iceberg directly,
Spark 3.5, Spark 3.5 + Comet, Sail. Same data (Iceberg tables in Polaris on S3), same 4 cores, one
engine at a time.

Reported per query: wall time at the client (plan + execute + fetch), engine CPU-seconds, peak engine
memory; first repetition reported separately as the cold run. For Spice + Cayenne also the one-off
cost of the copy: ingest time, bytes on disk, resident memory. Results are compared with Spark's.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import threading
import time

from harness import tpch
from harness.common import (CgroupStats, PeakSampler, PidStats, connect, decimal_loose, jvm_pid, log, same_rows, sh,
                            start_sail, start_spark_connect, stop_container, stop_proc, warm, write_json)
from harness.spice import spice as sp
from harness.spice import tpch as stpch
from harness.spice.suite_vortex import iceberg_bytes, mem


def bench(name, run_q, stats, reps, rows_out):
    res = {}
    for rep in range(reps):
        for q in range(1, 23):
            c0 = stats.cpu_seconds()
            try:
                with PeakSampler(stats) as ps:
                    rows, secs = run_q(q)
                r = {"s": round(secs, 3), "cpu_s": round(stats.cpu_seconds() - c0, 2), "peak_mb": round(ps.peak / 2**20)}
                if rep == 0:
                    rows_out[q] = rows
            except Exception as e:  # noqa: BLE001
                r = {"error": sp.err(e)[:300]}
                if any(x in str(e) for x in ("UNAVAILABLE", "Connection refused", "connection error")):
                    res.setdefault(q, []).append(r)
                    return {"queries": res, "aborted": f"server unreachable at rep{rep} q{q}"}
            res.setdefault(q, []).append(r)
            log(f"{name} rep{rep} q{q}: {r}")
    return {"queries": res}


def throughput(make_runner, streams, stats):
    lat, errs = [], []
    runners = [make_runner() for _ in range(streams)]

    def stream(i, run_q):
        order = list(range(1, 23))
        random.Random(i).shuffle(order)
        for q in order:
            t0 = time.perf_counter()
            try:
                run_q(q)
                lat.append(time.perf_counter() - t0)
            except Exception as e:  # noqa: BLE001
                errs.append(f"q{q}: {sp.err(e)[:150]}")
    c0 = stats.cpu_seconds()
    t0 = time.perf_counter()
    with PeakSampler(stats) as ps:
        ths = [threading.Thread(target=stream, args=(i, r)) for i, r in enumerate(runners)]
        [t.start() for t in ths]
        [t.join() for t in ths]
    wall = time.perf_counter() - t0
    lat.sort()
    n = len(lat)
    return {"streams": streams, "wall_s": round(wall, 2), "queries": n, "queries_per_hour": round(n / wall * 3600),
            "cpu_s": round(stats.cpu_seconds() - c0, 1), "peak_mb": round(ps.peak / 2**20),
            "latency_p50_s": round(lat[n // 2], 2) if n else None,
            "latency_p95_s": round(lat[max(int(n * .95) - 1, 0)], 2) if n else None,
            "error_count": len(errs), "errors": errs[:5]}


def spark_runner(port, ns):
    s = connect(port)
    warm(s)

    def run_q(q):
        rows, _, secs = tpch.run_query(s, q, ns)
        return tpch.canon_rows(rows), secs
    return run_q


def spice_runner(port=50051):
    f = sp.flight(port)

    def run_q(q):
        rows, _, secs, _ = stpch.run(f, q)
        return rows, secs
    return run_q


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sf", default="10")
    ap.add_argument("--engines", default="spice-cayenne,spice-direct,comet,spark,sail")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--throughput", type=int, default=4)
    a = ap.parse_args()
    ns = f"tpch_sf{a.sf}"
    out, rows = {}, {}
    name = f"spice-bench-sf{a.sf}"

    for eng in a.engines.split(","):
        log(f"===== {eng}")
        rows[eng] = {}
        try:
            if eng.startswith("spice"):
                accel = {"spice-cayenne": sp.cayenne(), "spice-arrow": {"enabled": True, "engine": "arrow"},
                         "spice-direct": None}[eng]
                b = sp.start_spice("spice-bench", sp.pod(datasets=sp.tpch_datasets(ns, accel)), cpus="4",
                                   memory="12g", ready_timeout=7200)
                stats = CgroupStats("spice-bench")
                out[eng] = {"ready_s": b["ready_s"], "bytes_on_disk": sp.du(sp.SPICE_DIR / "spice-bench"),
                            "memory_after_ready": mem("spice-bench")}
                out[eng].update(bench(eng, spice_runner(), stats, a.reps, rows[eng]))
                out[eng]["memory_after_queries"] = mem("spice-bench")
                if a.throughput:
                    out[eng]["throughput"] = throughput(spice_runner, a.throughput, stats)
                out[eng]["q15_variant"] = stpch.fallbacks()
                out[eng]["container_state_at_end"] = sp.state("spice-bench")
                out[eng]["log_tail"] = sp.logs("spice-bench", 30)[-3000:]
                stop_container("spice-bench")
            elif eng in ("spark", "comet"):
                proc, boot = start_spark_connect(port=15010, comet=(eng == "comet"), memory="10g")
                try:
                    stats = PidStats(jvm_pid(proc))
                    out[eng] = {"boot_s": round(boot, 1)}
                    out[eng].update(bench(eng, spark_runner(15010, ns), stats, a.reps, rows[eng]))
                    if a.throughput:
                        out[eng]["throughput"] = throughput(lambda: spark_runner(15010, ns), a.throughput, stats)
                finally:
                    stop_proc(proc)
                    sh("pkill -f SparkConnectServer", check=False)
                    time.sleep(5)
            elif eng == "sail":
                boot = start_sail("sail-bench", "spark", 50061, "local", {}, cpus="4", memory="12g")
                try:
                    stats = CgroupStats("sail-bench")
                    out[eng] = {"boot_s": round(boot, 1)}
                    out[eng].update(bench(eng, spark_runner(50061, ns), stats, a.reps, rows[eng]))
                    if a.throughput:
                        out[eng]["throughput"] = throughput(lambda: spark_runner(50061, ns), a.throughput, stats)
                    out[eng]["container_state_at_end"] = sp.state("sail-bench")
                finally:
                    stop_container("sail-bench")
        except Exception as e:  # noqa: BLE001
            out.setdefault(eng, {})["fatal"] = sp.err(e)
            for c in ("spice-bench", "sail-bench"):
                out[eng].setdefault("logs", {})[c] = sp.logs(c, 80)[-4000:]
                stop_container(c)
        if eng in out and "throughput" in out[eng]:
            log(f"{eng} throughput: {out[eng]['throughput']}")
        write_json(name, out)

    # correctness against Spark (or Comet when Spark was not run)
    refeng = "spark" if rows.get("spark") else ("comet" if rows.get("comet") else None)
    summ = {}
    for eng, r in out.items():
        if "queries" not in r:
            summ[eng] = {"fatal": r.get("fatal")}
            continue
        tot_s = tot_cpu = cold = 0.0
        errs, mism = [], []
        for q, reps in r["queries"].items():
            meas = [x for x in reps[1:] if "s" in x] or [x for x in reps if "s" in x]
            if not meas:
                errs.append(q)
                continue
            tot_s += statistics.median(x["s"] for x in meas)
            tot_cpu += statistics.median(x["cpu_s"] for x in meas)
            cold += reps[0].get("s", 0)
            if refeng and eng != refeng and q in rows[refeng] and q in rows[eng]:
                if not sp.close_enough(rows[eng][q], rows[refeng][q], tpch.ordered(q)):
                    mism.append(q)
        summ[eng] = {"total_warm_median_s": round(tot_s, 2), "total_cpu_s": round(tot_cpu, 2),
                     "total_cold_s": round(cold, 2), "errors": errs, "mismatches_vs_" + str(refeng): mism,
                     "ready_s": r.get("ready_s"), "boot_s": r.get("boot_s"),
                     "qph_4_streams": (r.get("throughput") or {}).get("queries_per_hour")}
    out["summary"] = summ
    try:
        s = None
        proc, _ = start_spark_connect(port=15010, memory="4g")
        s = connect(15010)
        out["iceberg_parquet_bytes"] = iceberg_bytes(s, ns)
        stop_proc(proc)
    except Exception as e:  # noqa: BLE001
        out["iceberg_parquet_bytes"] = sp.err(e)
    write_json(name, out)
    log(json.dumps(summ, indent=2))


if __name__ == "__main__":
    main()
