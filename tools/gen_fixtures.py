"""Synthetic event logs, one per diagnostic rule, plus a run pair for the diff
engine. Each log is a minimal but valid Spark 4 event log.

Usage: python3 tools/gen_fixtures.py testdata/fixtures
"""
import json
import os
import sys

out = sys.argv[1] if len(sys.argv) > 1 else "testdata/fixtures"
os.makedirs(out, exist_ok=True)

T0 = 1_796_400_000_000  # early December 2026


class Log:
    def __init__(self, app_id, name, props=None, start=T0):
        self.app_id, self.ev, self.t = app_id, [], start
        self.task_id = 0
        self.e({"Event": "SparkListenerLogStart", "Spark Version": "4.0.1"})
        self.e({"Event": "SparkListenerResourceProfileAdded", "Resource Profile Id": 0,
                "Executor Resource Requests": {"cores": {"Resource Name": "cores", "Amount": 4, "Discovery Script": "", "Vendor": ""}},
                "Task Resource Requests": {"cpus": {"Resource Name": "cpus", "Amount": 1.0}}})
        p = {"spark.app.name": name, "spark.app.id": app_id, "spark.master": "yarn", "spark.executor.memory": "8g",
             "spark.executor.cores": "4", "spark.sql.shuffle.partitions": "200"}
        p.update(props or {})
        self.e({"Event": "SparkListenerEnvironmentUpdate", "JVM Information": {"Java Version": "17.0.10 (Eclipse Adoptium)", "Java Home": "/opt/java", "Scala Version": "version 2.13.16"},
                "Spark Properties": p, "Hadoop Properties": {}, "System Properties": {}, "Metrics Properties": {}, "Classpath Entries": {}})
        self.e({"Event": "SparkListenerApplicationStart", "App Name": name, "App ID": app_id, "Timestamp": start, "User": "etl"})

    def e(self, d):
        self.ev.append(d)

    def executor(self, eid, t, cores=4):
        self.e({"Event": "SparkListenerExecutorAdded", "Timestamp": t, "Executor ID": str(eid),
                "Executor Info": {"Host": f"worker-{eid}", "Total Cores": cores, "Log Urls": {}, "Attributes": {}, "Resources": {}, "Resource Profile Id": 0}})

    def remove_executor(self, eid, t, reason):
        self.e({"Event": "SparkListenerExecutorRemoved", "Timestamp": t, "Executor ID": str(eid), "Removed Reason": reason})

    def stage_info(self, sid, name, n, sub=None, comp=None):
        d = {"Stage ID": sid, "Stage Attempt ID": 0, "Stage Name": name, "Number of Tasks": n,
             "RDD Info": [{"RDD ID": sid, "Name": f"rdd{sid}", "Callsite": name, "Parent IDs": [], "Storage Level": {"Use Disk": False, "Use Memory": False, "Use Off Heap": False, "Deserialized": False, "Replication": 1},
                           "Barrier": False, "DeterministicLevel": "DETERMINATE", "Number of Partitions": n, "Number of Cached Partitions": 0, "Memory Size": 0, "Disk Size": 0}],
             "Parent IDs": [], "Details": name, "Accumulables": [], "Resource Profile Id": 0, "Shuffle Push Enabled": False, "Shuffle Push Mergers Count": 0}
        if sub is not None:
            d["Submission Time"] = sub
        if comp is not None:
            d["Completion Time"] = comp
        return d

    def job(self, jid, sid, name, tasks, t, sql_id=None, executors=("1",)):
        """tasks: list of dicts with duration and optional metrics overrides."""
        props = {"spark.job.description": name}
        if sql_id is not None:
            props["spark.sql.execution.id"] = str(sql_id)
        self.e({"Event": "SparkListenerJobStart", "Job ID": jid, "Submission Time": t, "Stage Infos": [self.stage_info(sid, name, len(tasks))],
                "Stage IDs": [sid], "Properties": props})
        self.e({"Event": "SparkListenerStageSubmitted", "Stage Info": self.stage_info(sid, name, len(tasks), sub=t), "Properties": props})
        end = t
        slots = {}
        for i, tk in enumerate(tasks):
            ex = executors[i % len(executors)]
            launch = max(slots.get(ex, t), t) if tk.get("serial") else t + 10
            dur = tk["duration"]
            tid = self.task_id
            self.task_id += 1
            info = {"Task ID": tid, "Index": i, "Attempt": 0, "Partition ID": i, "Launch Time": launch, "Executor ID": ex, "Host": f"worker-{ex}",
                    "Locality": "PROCESS_LOCAL", "Speculative": False, "Getting Result Time": 0, "Finish Time": 0, "Failed": False, "Killed": False, "Accumulables": []}
            self.e({"Event": "SparkListenerTaskStart", "Stage ID": sid, "Stage Attempt ID": 0, "Task Info": info})
            fin = dict(info, **{"Finish Time": launch + dur})
            m = {"Executor Deserialize Time": 5, "Executor Deserialize CPU Time": 1000000, "Executor Run Time": dur - 10, "Executor CPU Time": (dur - 10) * 900000,
                 "Peak Execution Memory": tk.get("peak", 0), "Result Size": 1500, "JVM GC Time": tk.get("gc", 0), "Result Serialization Time": 0,
                 "Memory Bytes Spilled": tk.get("mem_spill", 0), "Disk Bytes Spilled": tk.get("disk_spill", 0),
                 "Shuffle Read Metrics": {"Remote Blocks Fetched": 1, "Local Blocks Fetched": 1, "Fetch Wait Time": 0, "Remote Bytes Read": tk.get("shuffle_read", 0),
                                          "Remote Bytes Read To Disk": 0, "Local Bytes Read": 0, "Total Records Read": 100, "Remote Requests Duration": 0},
                 "Shuffle Write Metrics": {"Shuffle Bytes Written": tk.get("shuffle_write", 0), "Shuffle Write Time": 0, "Shuffle Records Written": 0},
                 "Input Metrics": {"Bytes Read": tk.get("input", 0), "Records Read": 0}, "Output Metrics": {"Bytes Written": 0, "Records Written": 0}, "Updated Blocks": []}
            self.e({"Event": "SparkListenerTaskEnd", "Stage ID": sid, "Stage Attempt ID": 0, "Task Type": "ResultTask", "Task End Reason": {"Reason": "Success"},
                    "Task Info": fin, "Task Executor Metrics": {}, "Task Metrics": m})
            slots[ex] = launch + dur
            end = max(end, launch + dur)
        self.e({"Event": "SparkListenerStageCompleted", "Stage Info": self.stage_info(sid, name, len(tasks), sub=t, comp=end + 5)})
        self.e({"Event": "SparkListenerJobEnd", "Job ID": jid, "Completion Time": end + 6, "Job Result": {"Result": "JobSucceeded"}})
        return end + 6

    def sql(self, eid, desc, plan, t, metrics):
        self.e({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "executionId": eid, "rootExecutionId": eid, "description": desc,
                "details": "", "physicalPlanDescription": "== Physical Plan ==", "sparkPlanInfo": plan, "time": t, "modifiedConfigs": {}})
        self.e({"Event": "org.apache.spark.sql.execution.ui.SparkListenerDriverAccumUpdates", "executionId": eid, "accumUpdates": [[k, v] for k, v in metrics.items()]})

    def sql_end(self, eid, t):
        self.e({"Event": "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd", "executionId": eid, "time": t, "errorMessage": ""})

    def finish(self, t):
        self.e({"Event": "SparkListenerApplicationEnd", "Timestamp": t})
        with open(os.path.join(out, self.app_id), "w") as f:
            for d in self.ev:
                f.write(json.dumps(d, separators=(",", ":")) + "\n")  # compact, like Spark: listing matches on line prefixes


def node(name, simple, children=(), metrics=()):
    return {"nodeName": name, "simpleString": simple, "children": list(children),
            "metrics": [{"name": n, "accumulatorId": a, "metricType": ty} for (n, a, ty) in metrics]}


# 1. skew: 39 tasks of 5 s, one of 90 s
L = Log("app-fixture-skew", "fixture skew")
L.executor(1, T0 + 100)
L.executor(2, T0 + 100)
tasks = [{"duration": 5000, "shuffle_read": 10 << 20} for _ in range(39)] + [{"duration": 90_000, "shuffle_read": 900 << 20}]
end = L.job(0, 0, "join at etl.py:42", tasks, T0 + 1000, executors=("1", "2"))
L.finish(end + 100)

# 2. spill: 600 MiB to disk in a shuffle stage
L = Log("app-fixture-spill", "fixture spill")
L.executor(1, T0 + 100)
tasks = [{"duration": 4000, "disk_spill": 30 << 20, "mem_spill": 90 << 20, "shuffle_read": 200 << 20, "peak": 512 << 20} for _ in range(20)]
end = L.job(0, 0, "sortBy at etl.py:10", tasks, T0 + 1000)
L.finish(end + 100)

# 3. gc: 35% of run time in GC
L = Log("app-fixture-gc", "fixture gc")
L.executor(1, T0 + 100)
tasks = [{"duration": 10_010, "gc": 3500} for _ in range(20)]
end = L.job(0, 0, "map at etl.py:7", tasks, T0 + 1000)
L.finish(end + 100)

# 4. oom: executor killed by the cluster manager
L = Log("app-fixture-oom", "fixture oom")
L.executor(1, T0 + 100)
L.executor(2, T0 + 100)
end = L.job(0, 0, "collect at etl.py:3", [{"duration": 2000} for _ in range(4)], T0 + 1000)
L.remove_executor(2, end + 10, "Container killed by YARN for exceeding physical memory limits. 9.1 GB of 9 GB physical memory used. Exit code 137")
L.finish(end + 100)

# 5. small files: a scan of 5,000 files averaging 1 MiB
L = Log("app-fixture-small-files", "fixture small files")
L.executor(1, T0 + 100)
scan = node("Scan parquet spark_catalog.raw.clicks", "FileScan parquet spark_catalog.raw.clicks[user#1,ts#2] Batched: true, Location: InMemoryFileIndex(1 paths)[s3a://lake/raw/clicks]",
            metrics=[("number of files read", 101, "sum"), ("size of files read", 102, "size"), ("number of output rows", 103, "sum")])
plan = node("CollectLimit", "CollectLimit 10", [node("ColumnarToRow", "ColumnarToRow", [scan])])
L.sql(0, "SELECT * FROM raw.clicks LIMIT 10", plan, T0 + 900, {101: 5000, 102: 5000 * (1 << 20), 103: 10})
end = L.job(0, 0, "collect at etl.py:5", [{"duration": 3000, "input": 50 << 20} for _ in range(4)], T0 + 1000, sql_id=0)
L.sql_end(0, end + 1)
L.finish(end + 100)

# 6. idle: 4 executors x 4 cores for 10 minutes, one minute of work
L = Log("app-fixture-idle", "fixture idle")
for e in range(1, 5):
    L.executor(e, T0 + 100)
end = L.job(0, 0, "count at etl.py:2", [{"duration": 15_000} for _ in range(4)], T0 + 1000, executors=("1", "2", "3", "4"))
L.finish(T0 + 600_000)


# 7. broadcast misfire, and a run pair for the diff engine
def join_run(app_id, smj, start):
    props = {"spark.sql.autoBroadcastJoinThreshold": "-1"} if smj else {}
    L = Log(app_id, "nightly orders join", props, start=start)
    L.executor(1, start + 100)
    left = node("Exchange", "Exchange hashpartitioning(id#1, 200), ENSURE_REQUIREMENTS, [plan_id=1]",
                [node("Scan parquet spark_catalog.sales.orders", "FileScan parquet spark_catalog.sales.orders[id#1] Batched: true, Location: InMemoryFileIndex(1 paths)[file:/w/orders]",
                      metrics=[("number of files read", 201, "sum"), ("size of files read", 202, "size")])],
                [("data size", 203, "size")])
    right = node("Exchange", "Exchange hashpartitioning(id#9, 200), ENSURE_REQUIREMENTS, [plan_id=2]",
                 [node("Scan parquet spark_catalog.ref.countries", "FileScan parquet spark_catalog.ref.countries[id#9] Batched: true, Location: InMemoryFileIndex(1 paths)[file:/w/countries]",
                       metrics=[("number of files read", 204, "sum"), ("size of files read", 205, "size")])],
                 [("data size", 206, "size")])
    if smj:
        join = node("SortMergeJoin", "SortMergeJoin [id#1], [id#9], Inner", [node("Sort", "Sort [id#1 ASC NULLS FIRST], false, 0", [left]), node("Sort", "Sort [id#9 ASC NULLS FIRST], false, 0", [right])])
    else:
        join = node("BroadcastHashJoin", "BroadcastHashJoin [id#1], [id#9], Inner, BuildRight, false",
                    [left, node("BroadcastExchange", "BroadcastExchange HashedRelationBroadcastMode(List(input[0, int, false]),false), [plan_id=3]", [right])])
    write = node("Execute InsertIntoHadoopFsRelationCommand",
                 "Execute InsertIntoHadoopFsRelationCommand file:/w/out, false, Parquet, [path=file:/w/out], Overwrite, `spark_catalog`.`mart`.`orders_by_country`, org.apache.spark.sql.execution.datasources.InMemoryFileIndex(file:/w/out), [id]",
                 [node("WriteFiles", "WriteFiles", [join])])
    L.sql(0, "INSERT OVERWRITE mart.orders_by_country SELECT ...", write, start + 900,
          {201: 40, 202: 2 << 30, 203: 2 << 30, 204: 1, 205: 3 << 20, 206: 3 << 20})
    dur = 30_000 if smj else 8000
    end = L.job(0, 0, "save at orders.py:20", [{"duration": dur, "shuffle_read": 100 << 20} for _ in range(8)], start + 1000, sql_id=0)
    L.sql_end(0, end + 1)
    L.finish(end + 100)


join_run("app-fixture-join-good", False, T0 - 86_400_000)
join_run("app-fixture-join-smj", True, T0)


# 8. a Structured Streaming query whose input outpaces its processing
L = Log("app-fixture-streaming", "orders stream", start=T0)
L.executor(1, T0 + 100)
SQ = "org.apache.spark.sql.streaming.StreamingQueryListener$"


def iso(ms):
    import datetime
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


L.e({"Event": SQ + "QueryStartedEvent", "id": "6f1c0d2e-0000-4000-8000-000000000001", "runId": "9a7b5c3d-0000-4000-8000-000000000002",
     "name": "orders_to_lake", "timestamp": iso(T0 + 500)})
t = T0 + 1000
for b in range(20):
    end = L.job(b, b, f"start at stream.py:{b}", [{"duration": 1900} for _ in range(4)], t)
    L.e({"Event": SQ + "QueryProgressEvent", "progress": {
        "id": "6f1c0d2e-0000-4000-8000-000000000001", "runId": "9a7b5c3d-0000-4000-8000-000000000002", "name": "orders_to_lake",
        "timestamp": iso(t), "batchId": b, "batchDuration": end - t, "numInputRows": 4000,
        "inputRowsPerSecond": 4000.0 if b else "NaN", "processedRowsPerSecond": 2000.0,
        "durationMs": {"addBatch": end - t - 60, "getBatch": 5, "latestOffset": 20, "queryPlanning": 25, "walCommit": 10, "triggerExecution": end - t},
        "eventTime": {"watermark": iso(t - 60_000)},
        "stateOperators": [{"operatorName": "stateStoreSave", "numRowsTotal": 1000 * (b + 1), "numRowsUpdated": 1000, "memoryUsedBytes": 1 << 20}],
        "sources": [{"description": "KafkaV2[Subscribe[orders]]", "numInputRows": 4000, "inputRowsPerSecond": 4000.0, "processedRowsPerSecond": 2000.0,
                     "metrics": {"maxOffsetsBehindLatest": str(2000 * (b + 1)), "avgOffsetsBehindLatest": str(1000 * (b + 1))}}],
        "sink": {"description": "DeltaSink[s3a://lake/orders]", "numOutputRows": -1}, "observedMetrics": {}}})
    t = end + 10
L.e({"Event": SQ + "QueryTerminatedEvent", "id": "6f1c0d2e-0000-4000-8000-000000000001", "runId": "9a7b5c3d-0000-4000-8000-000000000002", "exception": None})
L.finish(t + 100)
print("wrote", len(os.listdir(out)), "logs to", out)
