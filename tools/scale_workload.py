"""Exercise the constrained profile on a disposable GitHub Actions runner.

Run with an already-built image, e.g. python3 tools/scale_workload.py ember:review.
The 20k short logs exercise actual indexing. The complementary Rust test
models the listing sizes and checks reads of 20k virtual 250 MB logs.
"""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import urllib.request


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def get(path):
    with urllib.request.urlopen("http://127.0.0.1:18182/v2/" + path, timeout=90) as r:
        return json.load(r)


def fixtures(logs, n):
    template = Path("testdata/fixtures/app-fixture-join-smj").read_text().splitlines()
    start = int(time.time() * 1000) - n * 10 - 60000
    for i in range(n):
        app = f"app-{i:05}"
        stamp = start + i * 10
        statement = json.loads(template[5])
        statement.update(description="SELECT count(*) FROM demo.orders", time=stamp + 50,
                         sparkPlanInfo=dict(nodeName="CometScan", simpleString="CometScan demo.orders",
                                            children=[], metadata={}, metrics=[]))
        events = [
            json.loads(template[0]), json.loads(template[2]),
            {"Event": "SparkListenerApplicationStart", "App Name": app, "App ID": app,
             "Timestamp": stamp, "User": "etl"},
            statement,
            {"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd",
             "executionId": 0, "time": stamp + 500, "errorMessage": ""},
            {"Event": "SparkListenerApplicationEnd", "Timestamp": stamp + 600},
        ]
        events[1]["Spark Properties"].update({"spark.app.id": app, "spark.app.name": app})
        (logs / app).write_text("".join(json.dumps(e, separators=(",", ":")) + "\n" for e in events))


def exercise(root, image, n):
    logs, data = root / "logs", root / "data"
    conf = root / "spark-defaults.conf"
    # Read exactly the Spark properties used in the chart override.
    props = Path("deploy/helm/ember/values-s3-5gb.yaml").read_text().split("sparkConf:\n")[1]
    conf.write_text("".join(line.strip().replace(': "', ' ').rstrip('"') + "\n"
                            for line in props.splitlines() if line.strip() and not line.lstrip().startswith("#")))
    logs.mkdir()
    fixtures(logs, n)
    for phase in ("index", "restart"):
        started = time.monotonic()
        cid = run("docker", "run", "-d", "--read-only", "--tmpfs", "/tmp", "--cpus=2",
                  "--memory=5000000000", "--memory-swap=5000000000",
                  "-v", f"{data}:/data", "-v", f"{logs}:/logs:ro", "-v", f"{conf}:/spark.conf:ro",
                  "-p", "127.0.0.1:18182:18080", "-e", "RUST_LOG=warn", image,
                  "serve", "--properties-file", "/spark.conf", "--conf", "spark.history.fs.logDirectory=file:///logs")
        try:
            peak = 0
            while True:
                if time.monotonic() - started > 600 or run("docker", "inspect", "-f", "{{.State.Running}}", cid) != "true":
                    raise RuntimeError("index timed out or container stopped")
                try:
                    status = get("status")
                except OSError:
                    time.sleep(0.5)
                    continue
                peak = max(peak, status["rssBytes"] or 0)
                assert not status["indexFailures"] and not status["listingFailures"] and not status["diskPressure"], status
                if status["scansDone"] > 0 and status["indexedApplications"] == n and not status["indexQueue"]:
                    break
                time.sleep(1)
            elapsed = time.monotonic() - started
            assert not status["warehouseEnabled"] and status["queryIndexBytes"] > 0
            assert status["availableBytes"] < 15_000_000_000
            assert len(get("apps?limit=500")) == min(n, 500)
            times = []
            for _ in range(3):
                result = get("queries?limit=200")
                assert result["matched"] == n, result["matched"]
                times.append(round(result["elapsedMs"], 2))
            row = result["hits"][0]
            assert get(f"queries/{row['appId']}/_/{row['key']}?plan=summary")["comet"]["summary"]["nativeOps"] == 1
            status = get("status")
            assert not status["appCacheBytes"], "summary triggered a replay"
            if phase == "restart":
                assert status["indexedThisRun"] == 0 and status["listingToRead"] == 0, status
            print(json.dumps(dict(phase=phase, engines=n, seconds=round(elapsed, 2),
                                  sampled_peak_rss=max(peak, status["rssBytes"]), search_ms=times,
                                  query_index_bytes=status["queryIndexBytes"],
                                  disk_used=run("sudo", "-n", "du", "-sB1", str(data)).split()[0])), flush=True)
        finally:
            subprocess.run(["docker", "logs", "--tail", "10", cid], check=False)
            run("docker", "rm", "-f", cid)


if __name__ == "__main__":
    if os.getenv("GITHUB_ACTIONS") != "true":
        raise SystemExit("Use a disposable GitHub Actions runner for this test.")
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        disk, data = root / "volume.img", root / "data"
        data.mkdir()
        run("truncate", "-s", "15000000000", disk)
        run("mkfs.ext4", "-q", "-m", "0", "-F", disk)
        run("sudo", "-n", "mount", "-o", "loop", disk, data)
        try:
            run("sudo", "-n", "chown", "65532:65532", data)
            exercise(root, sys.argv[1], 20_000)
        finally:
            run("sudo", "-n", "umount", data)
