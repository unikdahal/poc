"""Harder fixtures: multiple executors (local-cluster), speculation, killed tasks,
executor loss, block updates, stage executor metrics, exclusion on failure.

Usage: python3 gen_cluster.py <eventlog_dir> <which>
which: cluster | speculation | executor_loss | many_jobs
"""
import os
import signal
import subprocess
import sys
import threading
import time

from pyspark import TaskContext
from pyspark.sql import SparkSession, functions as F

out = os.path.abspath(sys.argv[1])
which = sys.argv[2]

conf = {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": "file://" + out,
    "spark.eventLog.compress": "false",
    "spark.eventLog.rolling.enabled": "false",
    "spark.eventLog.logBlockUpdates.enabled": "true",
    "spark.eventLog.logStageExecutorMetrics": "true",
    "spark.ui.enabled": "false",
    "spark.sql.shuffle.partitions": "6",
    "spark.executor.memory": "600m",
    "spark.task.maxFailures": "4",
}
master = "local-cluster[3,1,600]"
if which == "speculation":
    conf.update({
        "spark.speculation": "true",
        "spark.speculation.interval": "100ms",
        "spark.speculation.multiplier": "1.5",
        "spark.speculation.quantile": "0.5",
        "spark.speculation.efficiency.enabled": "false",
        "spark.speculation.minTaskRuntime": "10ms",
    })
if which == "executor_loss":
    conf.update({"spark.excludeOnFailure.enabled": "true",
                 "spark.excludeOnFailure.task.maxTaskAttemptsPerExecutor": "1",
                 "spark.excludeOnFailure.stage.maxFailedTasksPerExecutor": "1"})
if which == "many_jobs":
    master = "local[2]"
if which == "speculation":
    master = "local-cluster[4,1,600]"

b = SparkSession.builder.master(master).appName(f"shs-fixture-{which}")
for k, v in conf.items():
    b = b.config(k, v)
spark = b.getOrCreate()
sc = spark.sparkContext

if which == "cluster":
    rdd = sc.parallelize(range(60_000), 12).map(lambda x: (x % 50, x))
    rdd.persist()
    rdd.count()
    from pyspark import StorageLevel
    disk = sc.parallelize(range(20_000), 6).map(lambda x: x * 3).persist(StorageLevel.MEMORY_AND_DISK_2)
    disk.count()
    rdd.reduceByKey(lambda a, b: a + b, 9).collect()
    df = spark.range(0, 400_000).select((F.col("id") % 97).alias("k"), F.col("id").alias("v")).cache()
    df.count()
    df.groupBy("k").agg(F.sum("v"), F.max("v")).collect()
    df.join(df.limit(1000).withColumnRenamed("v", "w"), "k").count()
    rdd.unpersist()

    # a job that gets cancelled while running -> killed tasks
    def slow(it):
        time.sleep(3)
        return it

    def cancel_later():
        time.sleep(1.5)
        sc.cancelJobGroup("to-cancel")

    sc.setJobGroup("to-cancel", "this job is cancelled", interruptOnCancel=True)
    t = threading.Thread(target=cancel_later)
    t.start()
    try:
        sc.parallelize(range(6), 6).mapPartitions(slow).count()
    except Exception:
        pass
    t.join()
    sc.setJobGroup("after", "after cancel")
    sc.parallelize(range(100), 4).sum()

elif which == "speculation":
    def straggle(it):
        tc = TaskContext.get()
        if tc.partitionId() == 0 and tc.attemptNumber() == 0:
            time.sleep(15)
        else:
            time.sleep(0.5)
        return it

    sc.parallelize(range(100), 4).count()  # warm up python workers
    sc.parallelize(range(80), 16).mapPartitions(straggle).count()
    sc.parallelize(range(80), 16).mapPartitions(straggle).map(lambda x: (x % 3, x)).reduceByKey(lambda a, b: a + b).collect()

elif which == "executor_loss":
    # kill one executor JVM in the middle of a shuffle job
    def find_exec_pids():
        r = subprocess.run(["pgrep", "-f", "CoarseGrainedExecutorBackend"], capture_output=True, text=True)
        return [int(x) for x in r.stdout.split()]

    data = sc.parallelize(range(30_000), 9).map(lambda x: (x % 30, x))
    data.reduceByKey(lambda a, b: a + b).count()  # warm-up, map outputs everywhere

    def killer():
        time.sleep(2.5)
        pids = find_exec_pids()
        if pids:
            os.kill(pids[0], signal.SIGKILL)

    def slow_reduce(it):
        time.sleep(1.0)
        return it

    t = threading.Thread(target=killer)
    t.start()
    shuffled = data.reduceByKey(lambda a, b: a + b, 6)
    shuffled.mapPartitions(slow_reduce).map(lambda kv: (kv[0] % 5, kv[1])).reduceByKey(lambda a, b: a + b, 3).collect()
    t.join()

    def fail_on_some(it):
        tc = TaskContext.get()
        if tc.partitionId() % 3 == 0 and tc.attemptNumber() < 2:
            raise RuntimeError("induced failure for exclusion")
        return it

    sc.parallelize(range(60), 6).mapPartitions(fail_on_some).count()

elif which == "many_jobs":
    for i in range(30):
        sc.setJobDescription(f"tiny job {i}")
        sc.parallelize(range(10), 2).map(lambda x: x + 1).count()
    for i in range(8):
        spark.range(0, 1000 * (i + 1)).groupBy((F.col("id") % 7).alias("k")).count().collect()

time.sleep(1)
spark.stop()
