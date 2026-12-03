"""Spice distributed mode (Ballista): where work runs, task retry, scheduler failover.

Topology (docker, network `poc`): two schedulers sharing state on S3 (multi-active), two executors.
All four run the same spicepod (TPC-H datasets read from Iceberg).

Questions answered:
  placement   a query sent over Flight SQL (sync) vs the async API: which nodes burn CPU, and the plan
  correctness 22 queries through both paths against the Spark results (sf1)
  speed       sync vs async vs the single-node numbers (bench job), sf10
  executor    kill an executor during a sync query and during an async query
  scheduler   kill the scheduler that owns an async query; does the other one finish it
  vortex      can a Cayenne (Vortex) dataset take part in an async (distributed) query
"""

from __future__ import annotations

import argparse
import json
import statistics
import threading
import time

import requests

from harness import tpch as base_tpch
from harness.common import OUT, CgroupStats, log, sh, stop_container
from harness.spice import spice as sp
from harness.spice import tpch as stpch
from harness.spice.steps import Steps

NODES = {
    "spice-s1": {"role": "scheduler", "flight": 50051, "http": 8090, "cpus": "2", "memory": "4g"},
    "spice-s2": {"role": "scheduler", "flight": 50081, "http": 8095, "cpus": "1", "memory": "3g"},
    "spice-e1": {"role": "executor", "flight": 50082, "http": 8096, "cpus": "2", "memory": "5g"},
    "spice-e2": {"role": "executor", "flight": 50083, "http": 8097, "cpus": "2", "memory": "5g"},
}
STATE = {"s3_endpoint": "http://minio:9000", "s3_auth": "key", "s3_key": "admin", "s3_secret": "password",
         "s3_region": "us-east-1", "allow_http": "true"}


def cluster_pod(ns: str, run: str) -> dict:
    ds = sp.tpch_datasets(ns)
    # In cluster mode an accelerated dataset must be partitioned: each executor holds some partitions.
    ds.append(sp.iceberg_dataset("orders_vx", ns, "orders", sp.cayenne(partition_by=["bucket(4, o_orderkey)"])))
    return sp.pod(datasets=ds, runtime={"state": {"location": f"s3://raw/spice-state/{run}/", "params": STATE}})


CERTS = sp.SPICE_DIR / "certs"


def make_certs() -> None:
    """One CA and one node certificate valid for every node name (mTLS between cluster nodes).

    Executors refuse to start without mTLS or API-key auth: "Executor Flight server requires either
    API key auth or cluster mTLS"."""
    if (CERTS / "node.pem").exists():
        return
    CERTS.mkdir(parents=True, exist_ok=True)
    san = ",".join(f"DNS:{n}" for n in NODES) + ",DNS:localhost,IP:127.0.0.1"
    sh(f"cd {CERTS} && openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.pem -days 3 -subj /CN=poc-ca "
       f"&& openssl req -newkey rsa:2048 -nodes -keyout node.key -out node.csr -subj /CN=spice-node "
       f"&& printf 'subjectAltName={san}\\nextendedKeyUsage=serverAuth,clientAuth\\n' > ext.cnf "
       f"&& openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node.pem -days 3 -extfile ext.cnf "
       f"&& chmod a+r *")


def args_for(name: str, n: dict) -> list[str]:
    a = ["--http", "0.0.0.0:8090", "--flight", "0.0.0.0:50051", "--node-bind-address", "0.0.0.0:50052",
         "--node-advertise-address", name, "--node-mtls-ca-certificate-file", "/app/certs/ca.pem",
         "--node-mtls-certificate-file", "/app/certs/node.pem", "--node-mtls-key-file", "/app/certs/node.key"]
    if n["role"] == "scheduler":
        return a + ["--role", "scheduler"]
    return a + ["--role", "executor", "--scheduler-address", "https://spice-s1:50052"]


def start_node(name: str, pod: dict, ready=False) -> dict:
    make_certs()
    n = NODES[name]
    r = sp.start_spice(name, pod, flight=n["flight"], http=n["http"], cpus=n["cpus"], memory=n["memory"],
                       args=args_for(name, n), ready=False,
                       pre_start=lambda d: sh(f"mkdir -p {d}/certs && cp {CERTS}/ca.pem {CERTS}/node.pem {CERTS}/node.key {d}/certs/"))
    return r


def up(ns: str) -> dict:
    run = f"{ns}-{int(time.time())}"
    pod = cluster_pod(ns, run)
    out = {"spicepod": pod}
    for name in NODES:
        stop_container(name)
    t0 = time.time()
    for name in ("spice-s1", "spice-s2", "spice-e1", "spice-e2"):
        try:
            out[name] = start_node(name, pod)
        except Exception as e:  # noqa: BLE001
            out[name] = {"error": sp.err(e), "logs": sp.logs(name, 80)[-4000:]}
    for name in ("spice-s1", "spice-s2"):
        try:
            out[f"{name}_ready_s"] = round(sp.wait_ready(NODES[name]["http"], 900, name), 1)
        except Exception as e:  # noqa: BLE001
            out[f"{name}_ready_error"] = sp.err(e)
    out["cluster_ready_s"] = round(time.time() - t0, 1)
    out["executors_running"] = {n: sp.state(n) for n in ("spice-e1", "spice-e2")}
    out["executor_log_errors"] = {n: [l[:300] for l in sp.logs(n, 300).splitlines() if " ERROR " in l][-5:]
                                  for n in ("spice-e1", "spice-e2")}
    out["node_started_at"] = time.time()
    out["membership_log"] = [l for l in sp.logs("spice-s1", 500).splitlines()
                             if any(k in l.lower() for k in ("executor", "register", "scheduler"))][-20:]
    out["state_objects"] = state_objects(run)
    out["pod"] = pod
    return out


def state_objects(run: str) -> list:
    from harness.spice.suite_vortex import s3_list
    try:
        return s3_list("raw", f"spice-state/{run}/")[:50]
    except Exception as e:  # noqa: BLE001
        return [sp.err(e)]


# --------------------------------------------------------------------------- async API

def submit(sql: str, port: int = 8090) -> dict:
    r = requests.post(f"http://localhost:{port}/v1/queries", json={"sql": sql}, timeout=60)
    try:
        body = r.json()
    except ValueError:
        body = {"text": r.text[:1000]}
    return {"status_code": r.status_code, **body}


def poll(qid: str, port: int, timeout: float = 1800) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            r = requests.get(f"http://localhost:{port}/v1/queries/{qid}", headers={"Accept": "application/json"},
                             timeout=30)
            last = r.json() if r.headers.get("content-type", "").startswith("application/json") else {"text": r.text}
            if r.status_code == 404:
                last["http"] = 404
            st = str(last.get("status", "")).upper()
            if st in ("SUCCEEDED", "FAILED", "CANCELLED", "CLOSED"):
                last["_wait_s"] = round(time.time() - t0, 2)
                return last
        except Exception as e:  # noqa: BLE001
            last = {"poll_error": sp.err(e)}
        time.sleep(0.25)
    return {"timeout": True, "last": last}


def all_rows(qid: str, port: int, first: dict) -> list:
    rows = list((first.get("result") or {}).get("data_array") or [])
    nxt = (first.get("result") or {}).get("next_chunk_index")
    while nxt is not None:
        r = requests.get(f"http://localhost:{port}/v1/queries/{qid}/results/chunks/{nxt}",
                         headers={"Accept": "application/json"}, timeout=120).json()
        rows += r.get("data_array") or []
        nxt = r.get("next_chunk_index")
    return [list(x.values()) if isinstance(x, dict) else x for x in rows]


def run_async(sql: str, port: int = 8090) -> dict:
    t0 = time.perf_counter()
    s = submit(sql, port)
    if "query_id" not in s:
        return {"ok": False, "submit": s}
    done = poll(s["query_id"], port)
    out = {"query_id": s["query_id"], "status": done.get("status"), "s": round(time.perf_counter() - t0, 3)}
    if str(done.get("status")).upper() == "SUCCEEDED":
        out["rows"] = all_rows(s["query_id"], port, done)
        out["ok"] = True
    else:
        out["ok"] = False
        out["detail"] = {k: v for k, v in done.items() if k != "result"}
    return out


def loose(rows) -> list:
    def v(x):
        if x is None:
            return None
        try:
            return float(f"{float(x):.6g}")
        except (TypeError, ValueError):
            return str(x)[:19] if isinstance(x, str) and len(x) >= 10 and x[4:5] == "-" else str(x)
    return [[v(x) for x in r] for r in rows]


def loose_eq(a, b, ordered) -> bool:
    la, lb = loose(a), loose(b)
    if ordered:
        return la == lb
    k = lambda r: json.dumps(r, default=str)  # noqa: E731
    return sorted(la, key=k) == sorted(lb, key=k)


def sql_of(q: int) -> str:
    path = stpch.CTE / f"q{q}.sql" if q == 15 else base_tpch.QDIR / f"q{q}.sql"
    text = "\n".join(l for l in path.read_text().splitlines() if not l.strip().startswith("--"))
    return [s.strip() for s in text.split(";") if s.strip()][0]


# --------------------------------------------------------------------------- measurements

def cpu_by_node(fn):
    stats = {n: CgroupStats(n) for n in NODES if sp.running(n)}
    c0 = {n: s.cpu_seconds() for n, s in stats.items()}
    t0 = time.perf_counter()
    r = fn()
    wall = time.perf_counter() - t0
    return r, round(wall, 3), {n: round(s.cpu_seconds() - c0[n], 2) for n, s in stats.items()}


def placement(qs=(1, 3, 9, 18)) -> dict:
    f = sp.flight(50051)
    out = {}
    for q in qs:
        sql = sql_of(q)
        _, wall_s, cpu_s = cpu_by_node(lambda: f.table(sql))
        ra, wall_a, cpu_a = cpu_by_node(lambda: run_async(sql))
        plan = f.try_rows("EXPLAIN " + sql)
        out[f"q{q}"] = {"sync_wall_s": wall_s, "sync_cpu_s_by_node": cpu_s, "async_wall_s": wall_a,
                        "async_ok": ra.get("ok"), "async_cpu_s_by_node": cpu_a,
                        "sync_plan": "\n".join(str(r[-1]) for r in plan.get("rows", []))[:6000] or plan.get("error")}
        log(f"  placement q{q}: sync {wall_s}s {cpu_s} | async {wall_a}s {cpu_a}")
    try:
        ap = run_async("EXPLAIN " + sql_of(3))
        out["async_explain_q3"] = ap
    except Exception as e:  # noqa: BLE001
        out["async_explain_q3"] = sp.err(e)
    f.close()
    return out


def correctness_sf1() -> dict:
    f = sp.flight(50051)
    res = {}
    for q in range(1, 23):
        ref = json.loads((OUT / "ref" / f"tpch_sf1_q{q}.json").read_text())
        r = {}
        try:
            rows, _, secs, _ = stpch.run(f, q)
            r["sync_s"] = round(secs, 3)
            r["sync_match"] = loose_eq(rows, ref["rows"], base_tpch.ordered(q))
        except Exception as e:  # noqa: BLE001
            r["sync_error"] = sp.err(e)
        a = run_async(sql_of(q))
        r["async_s"] = a.get("s")
        if a.get("ok"):
            r["async_match"] = loose_eq(a["rows"], ref["rows"], base_tpch.ordered(q))
            if not r["async_match"]:
                r["async_head"], r["ref_head"] = a["rows"][:2], ref["rows"][:2]
        else:
            r["async_error"] = a
        res[f"q{q}"] = r
        log(f"  cluster sf1 q{q}: {r}")
    f.close()
    return {"queries": res,
            "sync_ok": sum(1 for v in res.values() if v.get("sync_match")),
            "async_ok": sum(1 for v in res.values() if v.get("async_match"))}


def speed(reps=2) -> dict:
    f = sp.flight(50051)
    res = {}
    for q in range(1, 23):
        sql = sql_of(q)
        xs, ys = [], []
        for _ in range(reps):
            try:
                t0 = time.perf_counter()
                f.table(sql)
                xs.append(time.perf_counter() - t0)
            except Exception as e:  # noqa: BLE001
                xs.append(None)
                res.setdefault(f"q{q}", {})["sync_error"] = sp.err(e)
            a = run_async(sql)
            ys.append(a["s"] if a.get("ok") else None)
            if not a.get("ok"):
                res.setdefault(f"q{q}", {})["async_error"] = {k: v for k, v in a.items() if k != "rows"}
        good = lambda z: [x for x in z if x is not None]  # noqa: E731
        res.setdefault(f"q{q}", {}).update({
            "sync_s": round(statistics.median(good(xs)), 3) if good(xs) else None,
            "async_s": round(statistics.median(good(ys)), 3) if good(ys) else None})
        log(f"  cluster speed q{q}: {res[f'q{q}']}")
    f.close()
    tot = lambda k: round(sum(v[k] for v in res.values() if v.get(k)), 2)  # noqa: E731
    return {"queries": res, "total_sync_s": tot("sync_s"), "total_async_s": tot("async_s")}


def kill_executor_sync(q=18, after=2.0) -> dict:
    f = sp.flight(50051)
    sql = sql_of(q)
    t0 = time.perf_counter()
    f.table(sql)
    base = time.perf_counter() - t0
    res = {}

    def go():
        try:
            t1 = time.perf_counter()
            f.table(sql)
            res["s"] = round(time.perf_counter() - t1, 2)
            res["ok"] = True
        except Exception as e:  # noqa: BLE001
            res["ok"] = False
            res["error"] = sp.err(e)
    th = threading.Thread(target=go)
    th.start()
    time.sleep(after)
    sh("docker kill spice-e2", check=False)
    th.join(1800)
    res["baseline_s"] = round(base, 2)
    res["killed_after_s"] = after
    f.close()
    return res


def kill_executor_async(q=18, after=2.0) -> dict:
    sql = sql_of(q)
    base = run_async(sql)
    s = submit(sql)
    time.sleep(after)
    sh("docker kill spice-e2", check=False)
    t0 = time.perf_counter()
    done = poll(s["query_id"], 8090)
    out = {"baseline_s": base.get("s"), "killed_after_s": after, "status": done.get("status"),
           "finished_after_kill_s": round(time.perf_counter() - t0, 2),
           "detail": {k: v for k, v in done.items() if k not in ("result",)}}
    if str(done.get("status")).upper() == "SUCCEEDED" and base.get("ok"):
        out["same_result_as_baseline"] = loose_eq(all_rows(s["query_id"], 8090, done), base["rows"], True)
    out["ok"] = str(done.get("status")).upper() == "SUCCEEDED"
    return out


def kill_scheduler_async(q=18, after=2.0) -> dict:
    sql = sql_of(q)
    s = submit(sql, 8090)
    time.sleep(after)
    sh("docker kill spice-s1", check=False)
    t0 = time.perf_counter()
    done = poll(s["query_id"], 8095, timeout=900)
    out = {"submitted_to": "spice-s1", "polled_on": "spice-s2", "killed_after_s": after,
           "status": done.get("status"), "resolved_after_kill_s": round(time.perf_counter() - t0, 2),
           "detail": {k: v for k, v in done.items() if k != "result"} if isinstance(done, dict) else done}
    if str(done.get("status")).upper() == "SUCCEEDED":
        out["rows"] = len(all_rows(s["query_id"], 8095, done))
    # does the surviving scheduler still serve sync and new async queries
    try:
        g = sp.flight(50081, tries=10)
        out["s2_sync_after"] = g.try_rows("SELECT count(*) FROM orders")
        g.close()
    except Exception as e:  # noqa: BLE001
        out["s2_sync_after"] = sp.err(e)
    out["s2_async_after"] = {k: v for k, v in run_async("SELECT count(*) FROM lineitem", 8095).items() if k != "rows"}
    out["s2_log_tail"] = [l for l in sp.logs("spice-s2", 400).splitlines()
                          if any(k in l.lower() for k in ("recover", "claim", "orphan", "job", "lease", "takeover"))][-25:]
    out["ok"] = str(done.get("status")).upper() == "SUCCEEDED"
    return out


def vortex_async() -> dict:
    f = sp.flight(50051)
    sync = f.try_rows("SELECT count(*), sum(o_totalprice) FROM orders_vx")
    asy = run_async("SELECT count(*), sum(o_totalprice) FROM orders_vx")
    join = run_async("SELECT o_orderstatus, count(*) FROM orders_vx o JOIN lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY 1")
    sync_join = f.try_rows("SELECT o_orderstatus, count(*) FROM orders_vx o JOIN lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY 1")
    plan = f.try_rows("EXPLAIN SELECT o_orderstatus, count(*) FROM orders_vx o JOIN lineitem l ON o.o_orderkey = l.l_orderkey GROUP BY 1")
    f.close()
    where = {n: {"vortex_files": len(sp.files(sp.SPICE_DIR / n, "*.vortex")), "bytes": sp.du(sp.SPICE_DIR / n)}
             for n in NODES}
    return {"sync": sync, "async": {k: v for k, v in asy.items()}, "async_join_with_iceberg": join,
            "sync_join_with_iceberg": sync_join, "sync_join_plan": "\n".join(str(r[-1]) for r in plan.get("rows", []))[:6000],
            "vortex_files_by_node": where}


def token_check(started) -> dict:
    """Polaris issues 1-hour tokens; an earlier run saw 401 'Failed to verify the token' after ~1 h."""
    if started and time.time() - started < 3800:
        time.sleep(3800 - (time.time() - started))  # past one token lifetime
    out = {"node_uptime_s": round(time.time() - started) if started else None}
    for port, name in ((50081, "spice-s2"), (50051, "spice-s1")):
        if not sp.running(name):
            continue
        try:
            g = sp.flight(port, tries=5)
            out[name] = g.try_rows("SELECT count(*) FROM orders")
            g.close()
        except Exception as e:  # noqa: BLE001
            out[name] = sp.err(e)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sf", default="10")
    a = ap.parse_args()
    st = Steps("spice-cluster")
    st.run("up_sf1", up, "tpch_sf1")
    st.run("vortex_dataset_in_async_query", vortex_async)
    st.run("correctness_sf1_sync_and_async", correctness_sf1)
    st.run(f"up_sf{a.sf}", up, f"tpch_sf{a.sf}")
    st.run(f"placement_sf{a.sf}", placement)
    st.run(f"speed_sf{a.sf}", speed)
    st.run("kill_executor_during_sync", kill_executor_sync)
    st.res["e2_restart"] = start_node("spice-e2", st.res[f"up_sf{a.sf}"]["pod"])
    time.sleep(15)
    st.run("kill_executor_during_async", kill_executor_async)
    st.res["e2_restart_2"] = start_node("spice-e2", st.res[f"up_sf{a.sf}"]["pod"])
    time.sleep(15)
    st.run("kill_scheduler_during_async", kill_scheduler_async)
    st.run("polaris_token_after_long_uptime", token_check, st.res[f"up_sf{a.sf}"].get("node_started_at"))
    st.save()


if __name__ == "__main__":
    main()
