"""Derive edge-case fixtures from real logs: speculative+killed attempts and a
multi-attempt (YARN-style) application."""
import json, sys, os
src_basic, src_cluster, out = sys.argv[1], sys.argv[2], sys.argv[3]

# 1) speculation: duplicate a task of stage 1 as a speculative attempt that is killed
lines = open(src_basic).read().splitlines()
new_id = "local-1796745700002"
old_id = json.loads(next(l for l in lines if '"SparkListenerApplicationStart"' in l))["App ID"]
res = []
injected = False
for l in lines:
    l = l.replace(old_id, new_id).replace("shs-fixture-basic", "shs-fixture-speculation")
    e = json.loads(l)
    res.append(json.dumps(e, separators=(",", ":")))
    if not injected and e["Event"] == "SparkListenerTaskEnd" and e["Stage ID"] == 1 and e["Task End Reason"]["Reason"] == "Success":
        ti = e["Task Info"]
        spec = dict(ti, **{"Task ID": 900000, "Attempt": 1, "Speculative": True,
                           "Launch Time": ti["Launch Time"] + 5, "Finish Time": ti["Finish Time"] + 7,
                           "Failed": False, "Killed": True, "Accumulables": []})
        start = {"Event": "SparkListenerTaskStart", "Stage ID": 1, "Stage Attempt ID": 0,
                 "Task Info": dict(spec, **{"Finish Time": 0, "Killed": False})}
        end = dict(e, **{"Task End Reason": {"Reason": "TaskKilled", "Kill Reason": "another attempt succeeded",
                                             "Accumulator Updates": []}, "Task Info": spec})
        res.insert(len(res) - 1, json.dumps(start, separators=(",", ":")))
        res.append(json.dumps(end, separators=(",", ":")))
        injected = True
open(os.path.join(out, new_id), "w").write("\n".join(res) + "\n")

# 2) two attempts of the same application
lines = open(src_cluster).read().splitlines()
for attempt, shift in (("1", 0), ("2", 120000)):
    res = []
    for l in lines:
        e = json.loads(l)
        if e["Event"] == "SparkListenerApplicationStart":
            e["App Attempt ID"] = attempt
            e["App ID"] = "app-20261208230000-0042"
            e["Timestamp"] += shift
        if e["Event"] == "SparkListenerApplicationEnd":
            e["Timestamp"] += shift
        res.append(json.dumps(e, separators=(",", ":")))
    open(os.path.join(out, f"app-20261208230000-0042_{attempt}"), "w").write("\n".join(res) + "\n")
