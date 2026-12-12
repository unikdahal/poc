"""Replay a million synthetic task events against a prebuilt Ember image.

From the repository root run python3 tools/task_workload.py podman ember:review.
Requires zstd, a Linux container runtime and a free loopback port 18083.
"""
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen

TASKS = 500_000
APP = "app-fixture-skew"
HOST = "http://127.0.0.1:18083"


def line(event):
    return (json.dumps(event, separators=(",", ":")) + "\n").encode()


def generate(path):
    events = [json.loads(s) for s in Path("testdata/fixtures", APP).read_text().splitlines()]
    # Reuse one task pair, changing its task, partition and index together.
    # Write to the compressor as we go so the generator stays small.
    pair = b""
    for name in ("SparkListenerTaskStart", "SparkListenerTaskEnd"):
        task = next(e for e in events if e["Event"] == name)
        for key in ("Task ID", "Index", "Partition ID"):
            task["Task Info"][key] = 987654321
        pair += line(task)
    assert pair.count(b"987654321") == 6
    with subprocess.Popen(["zstd", "-1", "-q", "-o", path], stdin=subprocess.PIPE) as proc:
        for event in events:
            if event["Event"].startswith("SparkListenerTask"):
                continue
            stages = event.get("Stage Infos", [])
            if "Stage Info" in event:
                stages = [event["Stage Info"]]
            for stage in stages:
                stage["Number of Tasks"] = TASKS
                stage["RDD Info"][0]["Number of Partitions"] = TASKS
            proc.stdin.write(line(event))
            if event["Event"] == "SparkListenerStageSubmitted":
                for i in range(TASKS):
                    proc.stdin.write(pair.replace(b"987654321", str(i).encode()))
        proc.stdin.close()
        if proc.wait():
            raise RuntimeError("zstd compression failed")


def get(path):
    with urlopen(HOST + path, timeout=180) as response:
        return json.load(response)


def check():
    start = time.monotonic()
    peak = 0
    while time.monotonic() - start < 240:
        time.sleep(0.5)
        try:
            status = get("/v2/status")
        except OSError:
            continue
        peak = max(status["rssBytes"], peak)
        assert not status["indexFailures"] and not status["listingFailures"], status
        if status["indexedApplications"] == 1:
            break
    else:
        raise TimeoutError("index did not finish")
    indexed = time.monotonic() - start
    base = f"/api/v1/applications/{APP}/"
    stage = get(base + "stages/0/0?details=false")
    job = get(base + "jobs/0")
    with urlopen(f"{HOST}/v2/apps/{APP}/timeline/tasks?stage=0&attempt=0", timeout=180) as response:
        data = response.read()
    assert data[:4] == b"EMB2"
    length = struct.unpack_from("<I", data, 4)[0]
    sample = json.loads(data[8:8 + length])["n"]
    assert job["numCompletedTasks"] == stage["numCompleteTasks"] == stage["numCompletedIndices"] == TASKS
    assert 0 < sample <= 20_000
    print(json.dumps(dict(index_seconds=round(indexed, 2), sampled_index_rss=peak,
                          completed_tasks=TASKS, retained_rows=sample)))


def exercise(runtime, image):
    with tempfile.TemporaryDirectory() as folder:
        logs = Path(folder)
        logs.chmod(0o755)
        generate(logs / f"{APP}.zstd")
        args = [runtime, "run", "-d", "--memory=5000000000", "--cpus=2", "--read-only", "--pull=never",
                "--tmpfs", "/data:rw,mode=1777,size=15000000000", "--tmpfs", "/tmp:rw,mode=1777",
                "-v", f"{logs}:/logs:ro,z", "-p", "127.0.0.1:18083:18080", image, "serve",
                "--conf", "spark.history.fs.logDirectory=file:///logs"]
        props = Path("deploy/helm/ember/values-s3-5gb.yaml").read_text().split("sparkConf:\n")[1]
        for item in props.splitlines():
            if item.strip() and not item.lstrip().startswith("#"):
                args.extend(["--conf", item.strip().replace(': "', '=').rstrip('"')])
        cid = subprocess.check_output(args, text=True).strip()
        try:
            check()
        finally:
            subprocess.run([runtime, "logs", "--tail", "6", cid], check=False)
            subprocess.run([runtime, "rm", "-f", cid], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    exercise(sys.argv[1], sys.argv[2])
