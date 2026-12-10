"""Differential test: replay every request captured from the real Spark History
Server against another server and compare status codes and bodies byte-for-byte.

Usage: python3 compare.py <golden_dir> <base_url> [--show N] [--filter substr]
"""
import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.request

ap = argparse.ArgumentParser()
ap.add_argument("golden")
ap.add_argument("base")
ap.add_argument("--show", type=int, default=10)
ap.add_argument("--filter", default=None)
args = ap.parse_args()


def fname(path):
    return re.sub(r"[^A-Za-z0-9._=-]+", "_", path.strip("/")) + ".json"


def fetch(path):
    try:
        with urllib.request.urlopen(args.base.rstrip("/") + path, timeout=120) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


SERVLET = re.compile(rb"ServletContainer-[0-9a-f]+")


def normalize(b):
    return SERVLET.sub(b"ServletContainer-X", b)


def first_diff(a, b, path="$"):
    if type(a) is not type(b):
        return f"{path}: type {type(a).__name__} vs {type(b).__name__}"
    if isinstance(a, dict):
        ka, kb = list(a.keys()), list(b.keys())
        if ka != kb:
            missing = [k for k in ka if k not in kb]
            extra = [k for k in kb if k not in ka]
            if missing or extra:
                return f"{path}: keys missing={missing[:5]} extra={extra[:5]}"
            return f"{path}: key order {ka[:8]} vs {kb[:8]}"
        for k in ka:
            d = first_diff(a[k], b[k], f"{path}.{k}")
            if d:
                return d
        return None
    if isinstance(a, list):
        if len(a) != len(b):
            return f"{path}: len {len(a)} vs {len(b)}"
        for i, (x, y) in enumerate(zip(a, b)):
            d = first_diff(x, y, f"{path}[{i}]")
            if d:
                return d
        return None
    if a != b:
        return f"{path}: {str(a)[:120]!r} vs {str(b)[:120]!r}"
    return None


# Values Spark derives from the wall clock (System.currentTimeMillis) for
# applications that are still running; they cannot be reproduced exactly.
VOLATILE = {"lastUpdated", "lastUpdatedEpoch", "duration", "totalDuration"}
INCOMPLETE = set()
try:
    for app in json.loads(open(os.path.join(args.golden, fname("/api/v1/applications")), "rb").read()):
        if not app["attempts"][0]["completed"]:
            INCOMPLETE.add(app["id"])
except Exception:
    pass


def strip_volatile(v):
    if isinstance(v, dict):
        return {k: ("<clock>" if k in VOLATILE else strip_volatile(x)) for k, x in v.items()}
    if isinstance(v, list):
        return [strip_volatile(x) for x in v]
    return v


def clock_only(path, want, got):
    if not any(a in path for a in INCOMPLETE) and path.split("?")[0] != "/api/v1/applications":
        return False
    try:
        a, b = json.loads(want), json.loads(got)
    except Exception:
        return False
    if path.split("?")[0] == "/api/v1/applications":
        a = [x if x["id"] not in INCOMPLETE else strip_volatile(x) for x in a]
        b = [x if x["id"] not in INCOMPLETE else strip_volatile(x) for x in b]
        return a == b
    return strip_volatile(a) == strip_volatile(b)


lines = open(os.path.join(args.golden, "index.txt")).read().split("\n")
clock = 0
total = same = 0
fails = []
for line in lines:
    if not line.strip():
        continue
    status, path = line.split(" ", 1)
    if args.filter and args.filter not in path:
        continue
    total += 1
    want = open(os.path.join(args.golden, fname(path)), "rb").read()
    got_status, got = fetch(path)
    if int(status) == got_status and normalize(want) == normalize(got):
        same += 1
        continue
    if int(status) == got_status and clock_only(path, want, got):
        clock += 1
        continue
    reason = f"status {status} vs {got_status}" if int(status) != got_status else "body"
    if reason == "body":
        try:
            d = first_diff(json.loads(want), json.loads(got))
            reason = d or "whitespace/format only"
        except Exception:
            reason = f"text: {want[:100]!r} vs {got[:100]!r}"
    fails.append((path, reason))

print(f"{same}/{total} responses byte-identical ({100.0 * same / max(total, 1):.2f}%); "
      f"{clock} differ only in wall-clock fields of running apps; {len(fails)} real mismatches")
buckets = {}
for p, r in fails:
    key = re.sub(r"local-\d+", "APP", re.sub(r"/\d+", "/N", p.split("?")[0]))
    buckets.setdefault(key, []).append((p, r))
for k, v in sorted(buckets.items(), key=lambda x: -len(x[1]))[: args.show]:
    print(f"  {len(v):5d}  {k}\n         e.g. {v[0][0]}\n         {v[0][1]}")
sys.exit(0 if not fails else 1)
