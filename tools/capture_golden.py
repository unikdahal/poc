"""Crawl a running Spark History Server's REST API and save every response.

Usage: python3 capture_golden.py <base_url> <out_dir>

Writes one file per request: <out_dir>/<sanitised path+query>.json, plus
<out_dir>/index.txt listing "<status> <path>" for every request made. The same
request list is replayed against another server by compare.py.
"""
import json
import os
import re
import sys
import urllib.error
import urllib.request

base = sys.argv[1].rstrip("/")
out = sys.argv[2]
os.makedirs(out, exist_ok=True)
index = []


def fname(path):
    return re.sub(r"[^A-Za-z0-9._=-]+", "_", path.strip("/")) + ".json"


def get(path, save=True):
    url = base + path
    try:
        with urllib.request.urlopen(url, timeout=120) as r:
            body = r.read()
            status = r.status
    except urllib.error.HTTPError as e:
        body = e.read()
        status = e.code
    index.append(f"{status} {path}")
    if save:
        with open(os.path.join(out, fname(path)), "wb") as f:
            f.write(body)
    try:
        return json.loads(body)
    except Exception:
        return None


def requests_for_app(prefix):
    paths = []
    p = prefix
    paths += [p + "/jobs", p + "/stages", p + "/executors", p + "/allexecutors",
              p + "/storage/rdd", p + "/environment", p + "/sql",
              p + "/sql?details=false", p + "/sql?planDescription=false",
              p + "/sql?offset=1&length=2",
              p + "/stages?details=true", p + "/stages?withSummaries=true",
              p + "/stages?status=complete", p + "/stages?status=failed",
              p + "/jobs?status=succeeded", p + "/jobs?status=failed",
              p + "/jobs/999999", p + "/stages/999999"]
    return paths


apps = get("/api/v1/applications")
get("/api/v1/version")
for q in ["status=completed", "status=running", "limit=2",
          "minDate=2026-12-08T15:59:00.000GMT", "maxDate=2026-12-08T15:59:00.000GMT",
          "minEndDate=2026-12-08T15:59:30.000GMT", "maxEndDate=2026-12-08T15:59:30.000GMT"]:
    get("/api/v1/applications?" + q)
get("/api/v1/applications/does-not-exist")
get("/api/v1/applications/does-not-exist/jobs")

for app in apps:
    app_id = app["id"]
    get(f"/api/v1/applications/{app_id}")
    for attempt in app["attempts"]:
        prefix = f"/api/v1/applications/{app_id}"
        if attempt.get("attemptId"):
            prefix += "/" + attempt["attemptId"]
        for path in requests_for_app(prefix):
            get(path)
        for job in get(prefix + "/jobs", save=False) or []:
            get(f"{prefix}/jobs/{job['jobId']}")
        for st in get(prefix + "/stages", save=False) or []:
            sid, aid = st["stageId"], st["attemptId"]
            get(f"{prefix}/stages/{sid}")
            get(f"{prefix}/stages/{sid}?details=false")
            get(f"{prefix}/stages/{sid}/{aid}")
            get(f"{prefix}/stages/{sid}/{aid}?details=false")
            get(f"{prefix}/stages/{sid}/{aid}?withSummaries=true")
            get(f"{prefix}/stages/{sid}/{aid}/taskSummary")
            get(f"{prefix}/stages/{sid}/{aid}/taskSummary?quantiles=0.01,0.5,0.99")
            get(f"{prefix}/stages/{sid}/{aid}/taskList")
            for sort in ["-runtime", "runtime", "ID", "-ID", "Duration", "-Duration"]:
                get(f"{prefix}/stages/{sid}/{aid}/taskList?sortBy={sort}&length=5")
            get(f"{prefix}/stages/{sid}/{aid}/taskList?offset=2&length=3")
            get(f"{prefix}/stages/{sid}/{aid}/taskList?status=failed")
        for rdd in get(prefix + "/storage/rdd", save=False) or []:
            get(f"{prefix}/storage/rdd/{rdd['id']}")
        for ex in get(prefix + "/sql", save=False) or []:
            get(f"{prefix}/sql/{ex['id']}")
            get(f"{prefix}/sql/{ex['id']}?details=false")

with open(os.path.join(out, "index.txt"), "w") as f:
    f.write("\n".join(index) + "\n")
print(f"captured {len(index)} requests")
