package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.concurrent.{Callable, ExecutionException, FutureTask, ThreadLocalRandom, TimeUnit, TimeoutException}
import scala.util.control.NonFatal

import org.apache.spark.SparkConf

/** One client-mode Spark driver per Pod. Only the Job controller starts a replacement. */
object KubernetesDriver {
  private[ha] val Retry = 1
  private[ha] val Terminal = 20

  private[ha] def configure(conf: SparkConf): Unit = configure(conf, sys.env)

  private[ha] def configure(conf: SparkConf, env: Map[String, String]): Unit = {
    def required(key: String): String = env.get(key).filter(_.nonEmpty).getOrElse(
      throw new IllegalArgumentException(s"Missing $key for Kubernetes driver"))
    require(conf.get("spark.master").startsWith("k8s://https://"),
      "Use the Kubernetes API over HTTPS")
    require(!conf.contains("spark.authenticate.secret") && !env.contains("_SPARK_AUTH_SECRET") &&
      !conf.contains("spark.executorEnv._SPARK_AUTH_SECRET") &&
      !conf.getAll.exists { case (key, _) =>
        key.startsWith("spark.kubernetes.authenticate.") && key.endsWith(".oauthToken")
      },
      "Use mounted authentication files on Kubernetes")
    val host = required("POD_IP")
    val uid = required("POD_UID")
    val auth = required("HA_SPARK_SECRET_FILE")
    conf.set("spark.submit.deployMode", "client")
      .set("spark.driver.host", host)
      .set("spark.driver.bindAddress", host)
      .set("spark.kubernetes.namespace", required("POD_NAMESPACE"))
      .set("spark.kubernetes.driver.pod.name", required("POD_NAME"))
      .set("spark.kubernetes.executor.podNamePrefix", s"ha-$uid")
      .set(s"spark.kubernetes.executor.label.${ExecutorReaper.DriverUid}", uid)
      .set("spark.kubernetes.executor.label.app.kubernetes.io/name", "batch-ha")
      .set("spark.kubernetes.executor.label.app.kubernetes.io/component", "executor")
      .set("spark.kubernetes.executor.container.image", required("HA_EXECUTOR_IMAGE"))
      .set("spark.kubernetes.authenticate.executor.serviceAccountName", "batch-ha-executor")
      .set("spark.kubernetes.executor.podTemplateFile",
        "/opt/batch-ha/deploy/kubernetes/executor.yaml")
      .set("spark.kubernetes.executor.deleteOnTermination", "true")
      .set("spark.kubernetes.driver.service.deleteOnTermination", "false")
      .set("spark.kubernetes.driver.ownPersistentVolumeClaim", "false")
      .set("spark.kubernetes.executor.disableConfigMap", "true")
      .set("spark.authenticate.secret.file", auth)
      .set("spark.authenticate.secret.driver.file", auth)
      .set("spark.authenticate.secret.executor.file", auth)
  }

  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: bin/ha pod RUN_ID JOB.properties")
    val batch = new Batch(args(1), args(0))
    val result = try {
      require(batch.production && batch.sparkConf.get("spark.master").startsWith("k8s://"),
        "A driver Pod requires production mode and a Kubernetes master")
      // The kubelet also checks this file if the entire JVM stops scheduling threads.
      val marker = Paths.get("/tmp/batch-ha-live")
      run(batch.db, batch.leaseMs, batch.maxAttempts, batch.limits,
        () => Files.write(marker, Array.empty[Byte]), code => Runtime.getRuntime.halt(code),
        request = Some(batch.hash)) {
        owner => Driver.run(batch, owner)
      }
    } finally batch.db.close()
    sys.exit(result)
  }

  private def outcome(state: String): Int = state match {
    case "SUCCEEDED" => 0
    case "FAILED" | "CANCELLED" | "REPLAY_BLOCKED" => Terminal
    case "READY" | "RUNNING" => Retry
  }

  /** A replacement may start before the old lease expires. Wait without starting Spark
    * or consuming a term. Once a term is claimed this JVM can never claim another. */
  private[ha] def run(db: RunStore, leaseMs: Long, maxAttempts: Int, limits: Deadlines,
      live: () => Unit, halt: Int => Unit, request: Option[String] = None)(start: Owner => Unit): Int = {
    val interval = math.max(1L, math.min(5000L, leaseMs / 4))
    var requested = System.nanoTime()
    var claim = request match {
      case Some(hash) => db.admit(hash, leaseMs, maxAttempts)
      case None => db.claim(leaseMs, maxAttempts)
    }
    while (claim.isEmpty) {
      val result = outcome(db.status.state)
      if (result != Retry) return result
      live()
      // Spread out contending replacements after a node outage.
      Thread.sleep(interval - ThreadLocalRandom.current().nextLong(1L + interval / 4))
      requested = System.nanoTime()
      claim = db.claim(leaseMs, maxAttempts)
    }
    val owner = claim.get
    val lease = new LeaseMonitor(leaseMs, requested)
    val driver = new FutureTask[Unit](new Callable[Unit] {
      override def call(): Unit = start(owner)
    })
    val thread = new Thread(driver, "ha-spark-driver")
    thread.setDaemon(true)

    def finished(waitMs: Long): Boolean = {
      try driver.get(waitMs, TimeUnit.MILLISECONDS)
      catch {
        case _: TimeoutException => return false
        case e: ExecutionException =>
          System.err.println(s"HA DRIVER_FAILED term=${owner.term} cause=${e.getCause.getClass.getName}")
      }
      true
    }

    // Spark shutdown can block. Never keep a revoked scheduler running or wait for
    // JVM shutdown hooks after a failed monitor decision. The DB fences every write.
    def stop(code: Int): Int = {
      if (!driver.isDone) halt(code)
      code
    }
    def monitorFailed(e: Throwable): Int = {
      System.err.println(s"HA MONITOR_FAILED term=${owner.term} cause=${e.getClass.getName}")
      stop(Retry)
    }
    try {
      try {
        live()
        // Admission can block in JDBC or return just as the JVM resumes. Never
        // launch a scheduler on the strength of an old claim response alone.
        if (System.nanoTime() - requested >= TimeUnit.MILLISECONDS.toNanos(interval)) {
          lease.renew(db.renew(owner, leaseMs))
        }
        println(s"HA START term=${owner.term} pid=${ProcessHandle.current().pid()}")
        thread.start()
        while (!finished(interval)) {
          lease.renew(db.monitor(owner, leaseMs, limits)) match {
            case Some(reason) =>
              System.err.println(s"HA REVOKED term=${owner.term} reason=$reason")
              return stop(Retry)
            case None => live()
          }
        }
        // Publication or quarantine already fenced this term. Only a still-running
        // attempt that returned without publishing can be released for another Pod.
        db.retry(owner)
        Retry
      } catch {
        case _: Fenced =>
          val current = db.status
          val result = outcome(current.state)
          if (current.term != owner.term || result == Retry)
            System.err.println(s"HA FENCED term=${owner.term} current=${current.term} state=${current.state}")
          if (result == 0) finished(10000L)
          stop(result)
      }
    } catch {
      case e: InterruptedException => monitorFailed(e)
      case NonFatal(e) => monitorFailed(e)
    }
  }
}
