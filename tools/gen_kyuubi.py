"""A Kyuubi-shaped event log: one long-lived SQL engine serving many
statements from several users, the way Kyuubi's Spark SQL engine runs them.

Each statement runs in a Spark job group whose description is the SQL text,
with the session user and statement id as job-local properties, exactly as
Kyuubi's SparkOperation sets them (setJobGroup(statementId, statement),
kyuubi.session.user, kyuubi.statement.id). Some statements fail on purpose.

Kyuubi's own SparkOperationEvent and SessionEvent are not written (they need
Kyuubi's classes), so statements that fail during analysis leave no trace in
these logs; ember-core's unit tests cover those events.

Usage: python3 gen_kyuubi.py <eventlog_dir> [statements]
"""
import os
import random
import sys
import uuid

from pyspark.sql import SparkSession

out = os.path.abspath(sys.argv[1])
n = int(sys.argv[2]) if len(sys.argv) > 2 else 120
random.seed(7)
# a fresh warehouse per run: the in-memory catalog forgets tables, so an
# existing location from an earlier run would make CREATE TABLE fail
wh = os.path.join(os.path.dirname(out), "kyuubi-warehouse", str(os.getpid()))

spark = (
    SparkSession.builder.master("local[4]")
    .appName("org.apache.kyuubi.engine.spark.SparkSQLEngine")
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", "file://" + out)
    .config("spark.eventLog.compress", "false")
    .config("spark.eventLog.rolling.enabled", "false")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.warehouse.dir", wh)
    .config("spark.kyuubi.engine.share.level", "USER")
    .getOrCreate()
)
sc = spark.sparkContext
users = ["asha", "vikram", "meera", "rohan", "etl_bot"]


def run(sql, user, session):
    stmt = str(uuid.UUID(int=random.getrandbits(128)))
    sc.setJobGroup(stmt, sql, interruptOnCancel=True)
    sc.setLocalProperty("kyuubi.session.user", user)
    sc.setLocalProperty("kyuubi.statement.id", stmt)
    try:
        spark.sql(sql).collect()
    except Exception:
        pass  # failed statements are part of the fixture
    finally:
        sc.setLocalProperty("kyuubi.session.user", None)
        sc.setLocalProperty("kyuubi.statement.id", None)


setup_session = str(uuid.UUID(int=random.getrandbits(128)))
run("CREATE DATABASE IF NOT EXISTS sales", "etl_bot", setup_session)
run("CREATE DATABASE IF NOT EXISTS ref", "etl_bot", setup_session)
run("CREATE TABLE IF NOT EXISTS sales.orders USING parquet AS SELECT id AS order_id, id % 997 AS customer_id, CAST(id % 5 AS INT) AS country_id, rand(1) * 100 AS amount FROM range(200000)", "etl_bot", setup_session)
run("CREATE TABLE IF NOT EXISTS ref.countries USING parquet AS SELECT id AS country_id, concat('C', id) AS country_name FROM range(5)", "etl_bot", setup_session)
run("CREATE TABLE IF NOT EXISTS sales.customers USING parquet AS SELECT id AS customer_id, concat('cust_', id) AS name, CAST(id % 3 AS INT) AS tier FROM range(997)", "etl_bot", setup_session)

templates = [
    "SELECT country_name, SUM(amount) AS revenue FROM sales.orders o JOIN ref.countries c ON o.country_id = c.country_id GROUP BY country_name ORDER BY revenue DESC",
    "SELECT customer_id, COUNT(*) AS orders FROM sales.orders WHERE amount > {a} GROUP BY customer_id ORDER BY orders DESC LIMIT {l}",
    "SELECT c.tier, AVG(o.amount) AS avg_amount FROM sales.orders o JOIN sales.customers c ON o.customer_id = c.customer_id WHERE o.order_id < {k} GROUP BY c.tier",
    "SELECT * FROM sales.orders WHERE order_id = {k}",
    "SELECT COUNT(DISTINCT customer_id) FROM sales.orders WHERE country_id IN ({i1}, {i2})",
    "INSERT INTO sales.orders SELECT id + 1000000, id % 997, CAST(id % 5 AS INT), {a} FROM range({l})",
    "SELECT o.order_id, c.name FROM sales.orders o JOIN sales.customers c ON o.customer_id = c.customer_id WHERE c.name LIKE 'cust_{i1}%'",
    "SELECT missing_column FROM sales.orders",  # analysis error
    "SELECT * FROM sales.does_not_exist",  # table not found
    "SELECT assert_true(amount < 99.{k}) FROM sales.orders",  # fails while running: a job failure
    "SELECT /*+ REPARTITION(8) */ customer_id, percentile_approx(amount, 0.95) AS p95 FROM sales.orders GROUP BY customer_id",
]
sessions = {u: str(uuid.UUID(int=random.getrandbits(128))) for u in users}
for i in range(n):
    u = random.choice(users)
    t = random.choice(templates)
    sql = t.format(a=random.randint(1, 90), l=random.choice([10, 50, 100, 500]), k=random.randint(1, 200000), i1=random.randint(0, 4), i2=random.randint(0, 4))
    run(sql, u, sessions[u])

spark.stop()
