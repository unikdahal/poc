"""Milestone 2 gate: a running application is followed incrementally.

Appends a real event log to `<id>.inprogress` in chunks over ~30 s (cutting
lines anywhere), while Ember (tailing on) and a second Ember with tailing off
(a full replay on every change, like Spark) watch the same directory. Checks:

  1. the app shows up in /api/v1/applications?status=running within 5 s;
  2. at pauses mid-stream, both servers return the same jobs/stages/executors
     (fields that depend on the wall clock are ignored);
  3. after the rename to the completed name, every endpoint and every stage's
     task list is byte-identical between the two, so no task was dropped or
     duplicated.

Usage: python3 tools/live_tail_test.py <ember binary> <completed event log> [seconds]
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

BIN, SRC = sys.argv[1], sys.argv[2]
SECONDS = float(sys.argv[3]) if len(sys.argv) > 3 else 30.0
WORK = tempfile.mkdtemp(prefix="ember-live-")
LOGS = os.path.join(WORK, "logs")
os.makedirs(LOGS)
name = os.path.basename(SRC)
live = os.path.join(LOGS, name + ".inprogress")


def start(port, tail, data):
    env = dict(os.environ, SPARK_HISTORY_OPTS=f"-Dspark.history.fs.logDirectory=file://{LOGS} -Dspark.history.ui.port={port} "
               f"-Dspark.history.fs.update.interval=1s -Dember.tail.enabled={'true' if tail else 'false'} -Dember.data.dir={data} -Dember.index.enabled={'true' if tail else 'false'}")
    p = subprocess.Popen([BIN], env=env, stdout=open(os.path.join(WORK, f"ember-{port}.log"), "w"), stderr=subprocess.STDOUT)
    for _ in range(100):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/api/v1/applications", timeout=2)
            return p
        except Exception:
            time.sleep(0.1)
    raise SystemExit(f"server on {port} did not start")


def get(port, path):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=600) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


# the driver's totalDuration is "now - start" for a running app, like duration
CLOCK = {"duration", "lastUpdated", "lastUpdatedEpoch", "totalDuration"}


def strip(v):
    if isinstance(v, dict):
        return {k: strip(x) for k, x in v.items() if k not in CLOCK}
    if isinstance(v, list):
        return [strip(x) for x in v]
    return v


def same(path, exact):
    a, b = get(TAIL, path), get(FULL, path)
    if exact:
        return a == b
    if a[0] != b[0]:
        return False
    try:
        return strip(json.loads(a[1])) == strip(json.loads(b[1]))
    except ValueError:
        return a[1] == b[1]


TAIL, FULL = 18411, 18412
p1 = start(TAIL, True, os.path.join(WORK, "data"))
p2 = start(FULL, False, os.path.join(WORK, "data2"))
size = os.path.getsize(SRC)
fails = []
try:
    src = open(SRC, "rb")
    out = open(live, "wb")
    t0 = time.time()
    seen_at = None
    written = 0
    chunk = max(1, size // int(SECONDS / 0.25))
    pauses = {int(size * f) for f in (0.2, 0.55, 0.85)}
    next_pause = sorted(pauses)
    app_id = None
    while written < size:
        buf = src.read(chunk)
        out.write(buf)
        out.flush()
        written += len(buf)
        if seen_at is None:
            st, body = get(TAIL, "/api/v1/applications?status=running")
            apps = json.loads(body) if st == 200 else []
            if apps:
                seen_at = time.time() - t0
                app_id = apps[0]["id"]
                print(f"visible as running after {seen_at:.1f} s")
        if next_pause and written >= next_pause[0]:
            next_pause.pop(0)
            time.sleep(2.5)  # let both servers scan the same bytes
            ok = all(same(f"/api/v1/applications/{app_id}/{r}", False) for r in ("jobs", "stages", "allexecutors", "sql"))
            print(f"at {written / size:.0%} of the log: tail {'matches' if ok else 'DIFFERS FROM'} full replay")
            if not ok:
                fails.append(f"mismatch at {written / size:.0%}")
        time.sleep(0.25)
    out.close()
    print(f"wrote {size / 1048576:.0f} MiB in {time.time() - t0:.1f} s")
    if seen_at is None or seen_at > 5:
        fails.append(f"not visible as running within 5 s (saw it at {seen_at})")
    os.rename(live, os.path.join(LOGS, name))
    time.sleep(3)
    st, body = get(TAIL, "/api/v1/applications?status=completed")
    if st != 200 or not json.loads(body):
        fails.append("not listed as completed after the rename")
    tail_src = json.loads(get(TAIL, f"/v2/apps/{app_id}/summary")[1])
    print("tail server built the completed app from:", tail_src.get("source"))
    paths = [f"/api/v1/applications/{app_id}/{r}" for r in ("jobs", "stages", "allexecutors", "executors", "sql", "environment", "storage/rdd")]
    stages = json.loads(get(FULL, f"/api/v1/applications/{app_id}/stages")[1])
    paths += [f"/api/v1/applications/{app_id}/stages/{s['stageId']}/{s['attemptId']}/taskList?length=1000000" for s in stages]
    bad = [p for p in paths if not same(p, True)]
    tasks = sum(len(json.loads(get(TAIL, p)[1])) for p in paths if "taskList" in p)
    print(f"after completion: {len(paths) - len(bad)}/{len(paths)} responses identical, {tasks} tasks compared")
    if bad:
        fails.append(f"{len(bad)} responses differ after completion, e.g. {bad[:3]}")
finally:
    p1.terminate()
    p2.terminate()
    shutil.rmtree(WORK, ignore_errors=True)
print("PASS" if not fails else "FAIL: " + "; ".join(fails))
sys.exit(1 if fails else 0)
