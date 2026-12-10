"""Generate a varied set of real Spark event logs for compatibility testing.

Usage: python3 gen_workloads.py <eventlog_dir> <which>
which: basic | zstd | lz4 | snappy | rolling | inprogress | big
"""
import os
import sys
import time

from pyspark import TaskContext
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType

out = os.path.abspath(sys.argv[1])
which = sys.argv[2]

conf = {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": "file://" + out,
    "spark.ui.enabled": "false",
    "spark.sql.shuffle.partitions": "8",
    "spark.task.maxFailures": "3",
}
# Spark 4 defaults to compressed + rolling logs; pin explicitly per fixture.
conf["spark.eventLog.compress"] = "false"
conf["spark.eventLog.rolling.enabled"] = "false"
if which in ("zstd", "lz4", "snappy"):
    conf["spark.eventLog.compress"] = "true"
    conf["spark.eventLog.compression.codec"] = which
if which in ("rolling", "big"):
    conf["spark.eventLog.rolling.enabled"] = "true"
    conf["spark.eventLog.rolling.maxFileSize"] = "10m"
if which == "big":
    conf["spark.eventLog.compress"] = "true"
    conf["spark.eventLog.compression.codec"] = "zstd"

b = SparkSession.builder.master("local[4,3]").appName(f"shs-fixture-{which}")
for k, v in conf.items():
    b = b.config(k, v)
spark = b.getOrCreate()
sc = spark.sparkContext


def basic_workload():
    sc.setJobGroup("etl", "RDD warm-up jobs")
    rdd = sc.parallelize(range(100_000), 8)
    acc = sc.accumulator(0)

    def count_even(x):
        if x % 2 == 0:
            acc.add(1)
        return x

    rdd.map(count_even).count()
    rdd.map(lambda x: (x % 13, x)).reduceByKey(lambda a, b: a + b).collect()
    sc.setJobDescription("cached rdd")
    cached = rdd.map(lambda x: x * 2).cache()
    cached.count()
    cached.sum()
    cached.unpersist()

    # Task that fails on its first attempt, then succeeds on retry.
    def flaky(it):
        tc = TaskContext.get()
        if tc.partitionId() == 3 and tc.attemptNumber() == 0:
            raise RuntimeError("simulated transient failure")
        return it

    sc.setJobDescription("flaky job with retried task")
    sc.parallelize(range(1000), 6).mapPartitions(flaky).count()

    # Job that fails outright.
    def always_fail(x):
        if x == 7:
            raise ValueError("simulated permanent failure")
        return x

    sc.setJobDescription("job that fails")
    try:
        sc.parallelize(range(20), 2).map(always_fail).collect()
    except Exception:
        pass

    sc.setJobGroup("sql", "DataFrame / SQL queries")
    orders = spark.range(0, 200_000).select(
        F.col("id").alias("order_id"),
        (F.col("id") % 1000).alias("cust_id"),
        (F.rand(seed=1) * 100).alias("amount"),
    )
    customers = spark.range(0, 1000).select(
        F.col("id").alias("cust_id"), F.concat(F.lit("c"), F.col("id")).alias("name")
    )
    orders.createOrReplaceTempView("orders")
    customers.createOrReplaceTempView("customers")
    spark.sql(
        "SELECT c.name, count(*) n, sum(o.amount) s FROM orders o JOIN customers c "
        "ON o.cust_id = c.cust_id GROUP BY c.name ORDER BY s DESC LIMIT 10"
    ).collect()

    # Skewed aggregation: most rows go to one key.
    skew = spark.range(0, 300_000).select(
        F.when(F.col("id") < 250_000, F.lit(0)).otherwise(F.col("id") % 50).alias("k"),
        F.col("id").alias("v"),
    )
    skew.groupBy("k").agg(F.sum("v"), F.count("*")).collect()

    df = orders.repartition(16, "cust_id").persist()
    df.count()
    df.groupBy("cust_id").agg(F.avg("amount")).orderBy("cust_id").limit(5).collect()
    df.unpersist()

    plus_one = F.udf(lambda x: x + 1, IntegerType())
    spark.range(0, 5000).select(plus_one(F.col("id").cast("int")).alias("p")).agg(F.sum("p")).collect()

    try:
        spark.sql("SELECT assert_true(id < 10) FROM range(100)").collect()
    except Exception:
        pass


def many_tasks(rounds, parts):
    for r in range(rounds):
        sc.setJobDescription(f"wide job {r}")
        (
            sc.parallelize(range(parts * 10), parts)
            .map(lambda x: (x % 97, x))
            .reduceByKey(lambda a, b: a + b, parts // 2)
            .count()
        )


if which in ("basic", "zstd", "lz4", "snappy"):
    basic_workload()
elif which == "rolling":
    basic_workload()
    many_tasks(6, 1000)
elif which == "big":
    many_tasks(int(os.environ.get("BIG_ROUNDS", "40")), 2000)
elif which == "inprogress":
    sc.parallelize(range(1000), 4).count()
    spark.range(0, 1000).groupBy((F.col("id") % 3).alias("k")).count().collect()
    time.sleep(1)
    os._exit(0)  # leave the log as .inprogress

spark.stop()
