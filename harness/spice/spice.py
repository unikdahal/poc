"""Spice.ai OSS runtime: spicepod builders, container lifecycle, Flight SQL (ADBC) and HTTP clients.

Every Spice container joins the `poc` docker network, so it reaches Polaris at http://polaris:8181
and RustFS at http://minio:9000, exactly like the Sail containers.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from pathlib import Path

import requests
import yaml

from harness.common import CATALOG, S3, canon, log, sh, stop_container, wait_port

SPICE_IMAGE = os.environ.get("SPICE_IMAGE", "spiceai/spiceai:2.4.3")
SPICE_DIR = Path(os.environ.get("POC_SPICE_DIR", "/tmp/spice"))
POLARIS_IN = "http://polaris:8181/api/catalog"
TPCH = ["nation", "region", "part", "supplier", "partsupp", "customer", "orders", "lineitem"]


# --------------------------------------------------------------------------- spicepod builders

def ice_params(variant: str = "warehouse") -> dict:
    """Iceberg REST params for Polaris. Auth is OAuth2 client credentials, so Spice refreshes its own token."""
    p = {
        "iceberg_oauth2_credential": "root:s3cr3t",
        "iceberg_oauth2_scope": "PRINCIPAL_ROLE:ALL",
        "iceberg_oauth2_server_url": f"{POLARIS_IN}/v1/oauth/tokens",
        "iceberg_s3_endpoint": "http://minio:9000",
        "iceberg_s3_access_key_id": S3["key"],
        "iceberg_s3_secret_access_key": S3["secret"],
        "iceberg_s3_region": S3["region"],
        "iceberg_s3_path_style_access": "true",
    }
    if variant == "warehouse":
        p["iceberg_warehouse"] = CATALOG
    return p


def ice_url(namespace: str | None = None, table: str | None = None, variant: str = "warehouse") -> str:
    base = f"{POLARIS_IN}/v1/{CATALOG}/namespaces" if variant == "prefix" else f"{POLARIS_IN}/v1/namespaces"
    if namespace:
        base += f"/{namespace}"
    if table:
        base += f"/tables/{table}"
    return f"iceberg:{base}"


def catalog(name: str, include: list[str] | None = None, access: str = "read_write",
            variant: str = "warehouse", namespace: str | None = None) -> dict:
    c = {"from": ice_url(namespace, variant=variant), "name": name, "access": access,
         "params": ice_params(variant)}
    if include:
        c["include"] = include
    return c


def cayenne(mode: str = "file", refresh_mode: str = "full", **extra) -> dict:
    a = {"enabled": True, "engine": "cayenne", "mode": mode, "refresh_mode": refresh_mode}
    params = extra.pop("params", None)
    a.update(extra)
    if params:
        a["params"] = params
    return a


def iceberg_dataset(name: str, namespace: str, table: str, acceleration: dict | None = None,
                    **extra) -> dict:
    d = {"from": ice_url(namespace, table), "name": name, "params": ice_params()}
    if acceleration:
        d["acceleration"] = acceleration
    d.update(extra)
    return d


def tpch_datasets(namespace: str, acceleration: dict | None = None) -> list[dict]:
    return [iceberg_dataset(t, namespace, t, dict(acceleration) if acceleration else None) for t in TPCH]


def pod(datasets: list | None = None, catalogs: list | None = None, runtime: dict | None = None) -> dict:
    p = {"version": "v1", "kind": "Spicepod", "name": "poc"}
    # The SQL results cache (on by default, 1 s TTL) would answer repeated benchmark queries from memory.
    p["runtime"] = {"caching": {"sql_results": {"enabled": False}}}
    if runtime:
        p["runtime"].update(runtime)
    if catalogs:
        p["catalogs"] = catalogs
    if datasets:
        p["datasets"] = datasets
    return p


# --------------------------------------------------------------------------- container lifecycle

def start_spice(name: str, spicepod: dict, flight: int = 50051, http: int = 8090, cpus: str | None = "4",
                memory: str | None = "12g", args: list[str] | None = None, ready: bool = True,
                ready_timeout: float = 3600, keep_data: bool = False, extra_ports: list[str] | None = None,
                env: dict | None = None, pre_start=None) -> dict:
    """Start spiced in a container. Returns timings: port open, ready (all datasets loaded)."""
    stop_container(name)
    d = SPICE_DIR / name
    if d.exists() and not keep_data:
        sh(f"sudo rm -rf {d}", check=False)
    d.mkdir(parents=True, exist_ok=True)
    (d / "spicepod.yaml").write_text(yaml.safe_dump(spicepod, sort_keys=False))
    # the image runs as a non-root user: it must be able to create .spice/ (lock, data, metastore)
    if pre_start:
        pre_start(d)
    sh(f"sudo chmod -R a+rwX {d}", check=False)
    limits = (f"--cpus {cpus} " if cpus else "") + (f"--memory {memory} " if memory else "")
    ports = f"-p {flight}:50051 -p {http}:8090 " + " ".join(f"-p {p}" for p in (extra_ports or []))
    envs = " ".join(f"-e {k}={json.dumps(v)}" for k, v in (env or {}).items())
    argv = " ".join(args or ["--http", "0.0.0.0:8090", "--flight", "0.0.0.0:50051"])
    t0 = time.time()
    sh(f"docker run -d --name {name} --hostname {name} --network poc {limits}{ports} {envs} "
       f"-v {d}:/app -w /app {SPICE_IMAGE} {argv}")
    out = {"container": name, "image": SPICE_IMAGE}
    wait_port(http, timeout=300)
    out["port_open_s"] = round(time.time() - t0, 2)
    if ready:
        out["ready_s"] = round(wait_ready(http, ready_timeout, name) + out["port_open_s"], 2)
    log(f"spice {name}: {out}")
    return out


def wait_ready(http: int, timeout: float, name: str | None = None) -> float:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            r = requests.get(f"http://localhost:{http}/v1/ready", timeout=5)
            if r.status_code == 200:
                return time.time() - t0
            last = f"{r.status_code} {r.text[:200]}"
        except Exception as e:  # noqa: BLE001
            last = str(e)[:200]
        if time.time() - t0 > 120:
            bad = [d for d in datasets_status(http) if isinstance(d, dict) and d.get("status") == "Error"]
            if bad:
                raise RuntimeError(f"datasets in Error after 120s: " + json.dumps(bad)[:3000])
        if name and not running(name):
            raise RuntimeError(f"spice container {name} exited: {state(name)}\n{logs(name, 60)}")
        time.sleep(1)
    raise TimeoutError(f"spice not ready after {timeout}s: {last}")


def running(name: str) -> bool:
    return sh(f"docker inspect -f '{{{{.State.Running}}}}' {name}", check=False).strip() == "true"


def state(name: str) -> str:
    return sh(f"docker inspect -f '{{{{.State.Status}}}} oom={{{{.State.OOMKilled}}}} exit={{{{.State.ExitCode}}}}' "
              f"{name}", check=False).strip()


def logs(name: str, tail: int = 200) -> str:
    return sh(f"docker logs --tail {tail} {name} 2>&1", check=False)


def du(path: Path | str) -> int:
    out = sh(f"sudo du -sb {path} 2>/dev/null", check=False).split()
    return int(out[0]) if out and out[0].isdigit() else -1


def files(path: Path | str, pattern: str = "*") -> list[str]:
    out = sh(f"sudo find {path} -type f -name '{pattern}' 2>/dev/null", check=False)
    return [l for l in out.splitlines() if l.strip()]


# --------------------------------------------------------------------------- clients

def norm(v):
    """Spice returns tz-aware timestamps where Spark (session tz UTC) returns naive ones."""
    if isinstance(v, dt.datetime) and v.tzinfo is not None:
        v = v.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return canon(v)


def close_enough(a: list, b: list, ordered: bool, rel: float = 1e-6) -> bool:
    """Same rows when every numeric value agrees to `rel` (decimal scale and rounding mode ignored)."""
    def num(x):
        if isinstance(x, bool) or x is None:
            return x
        try:
            return float(x)
        except (TypeError, ValueError):
            return x

    def eq(x, y):
        x, y = num(x), num(y)
        if isinstance(x, float) and isinstance(y, float):
            return x == y or abs(x - y) <= rel * max(abs(x), abs(y))
        return x == y
    if len(a) != len(b):
        return False
    if not ordered:
        k = lambda r: json.dumps([str(v) for v in r])  # noqa: E731
        a, b = sorted(a, key=k), sorted(b, key=k)
    return all(len(r) == len(s) and all(eq(x, y) for x, y in zip(r, s)) for r, s in zip(a, b))


def arrow_rows(tbl) -> list:
    cols = [c.to_pylist() for c in tbl.columns]
    return [[norm(v) for v in r] for r in zip(*cols)] if cols else []


class Flight:
    """Flight SQL client through the ADBC driver: the protocol the production frontend speaks."""

    def __init__(self, port: int = 50051, host: str = "localhost"):
        import adbc_driver_flightsql.dbapi as fs

        self.uri = f"grpc://{host}:{port}"
        self.conn = fs.connect(self.uri, autocommit=True)

    def table(self, sql: str):
        cur = self.conn.cursor()
        try:
            cur.execute(sql)
            return cur.fetch_arrow_table()
        finally:
            cur.close()

    def timed(self, sql: str):
        t0 = time.perf_counter()
        tbl = self.table(sql)
        return tbl, time.perf_counter() - t0

    def rows(self, sql: str) -> list:
        return arrow_rows(self.table(sql))

    def scalar(self, sql: str):
        r = self.rows(sql)
        return r[0][0] if r else None

    def try_rows(self, sql: str) -> dict:
        t0 = time.perf_counter()
        try:
            tbl = self.table(sql)
            return {"ok": True, "s": round(time.perf_counter() - t0, 3), "rows": arrow_rows(tbl),
                    "names": tbl.column_names, "types": [str(t) for t in tbl.schema.types]}
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "s": round(time.perf_counter() - t0, 3), "error": err(e)}

    def close(self):
        try:
            self.conn.close()
        except Exception:  # noqa: BLE001
            pass


def flight(port: int = 50051, tries: int = 60) -> Flight:
    last = None
    for _ in range(tries):
        try:
            f = Flight(port)
            f.table("SELECT 1")
            return f
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(1)
    raise RuntimeError(f"flight not reachable on {port}: {last}")


def err(e: Exception) -> str:
    s = str(e).replace("\n", " ")
    return s[:600]


def http_sql(sql: str, port: int = 8090, timeout: float = 600) -> dict:
    t0 = time.perf_counter()
    r = requests.post(f"http://localhost:{port}/v1/sql", data=sql.encode(),
                      headers={"Content-Type": "text/plain", "Accept": "application/json"}, timeout=timeout)
    return {"status": r.status_code, "s": round(time.perf_counter() - t0, 3),
            "body": r.json() if r.headers.get("content-type", "").startswith("application/json") else r.text[:2000]}


def refresh(dataset: str, port: int = 8090, body: dict | None = None) -> dict:
    r = requests.post(f"http://localhost:{port}/v1/datasets/{dataset}/acceleration/refresh",
                      json=body or {}, timeout=60)
    return {"status": r.status_code, "body": r.text[:500]}


def datasets_status(port: int = 8090) -> list:
    try:
        r = requests.get(f"http://localhost:{port}/v1/datasets", params={"status": "true"}, timeout=10)
        return r.json()
    except Exception as e:  # noqa: BLE001
        return [{"error": err(e)}]


def wait_rows(f: Flight, sql: str, want, timeout: float = 180, every: float = 0.5) -> float | None:
    """Seconds until `sql` returns the scalar `want`; None on timeout."""
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if f.scalar(sql) == want:
                return round(time.time() - t0, 2)
        except Exception:  # noqa: BLE001
            pass
        time.sleep(every)
    return None
