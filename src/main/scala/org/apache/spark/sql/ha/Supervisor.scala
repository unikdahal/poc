package org.apache.spark.sql.ha

import java.io.File
import java.nio.file.Files
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.control.NonFatal

import org.apache.spark.SparkContext
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted, SparkListenerTaskEnd}
import org.apache.spark.util.ThreadUtils

/** The supervisor alone renews ownership. Heartbeats from the child never extend a lease. */
private[ha] final class DriverHealth(batch: Batch, owner: Owner, sc: SparkContext)
    extends SparkListener with AutoCloseable {
  private val progress = new AtomicBoolean(true)
  private var lastContact = System.nanoTime()
  private val worker = Executors.newSingleThreadScheduledExecutor(
    ThreadUtils.namedThreadFactory("ha-driver-pulse"))
  private val interval = math.min(5000L, batch.limits.heartbeat / 4)
  sc.addSparkListener(this)
  worker.scheduleWithFixedDelay(new Runnable {
    override def run(): Unit = {
      if (!sc.isStopped && sc.dagScheduler.eventProcessLoop.isActive) {
        val advanced = progress.getAndSet(false)
        try {
          batch.db.pulse(owner, sc.applicationId, advanced)
          lastContact = System.nanoTime()
        }
        catch {
          case _: Fenced =>
            worker.shutdown()
            // The old supervisor might be gone. Stop orphan scheduler work promptly.
            sc.cancelAllJobs()
            if (!Set("SUCCEEDED", "REPLAY_BLOCKED")(batch.db.status.state)) sc.stop()
          case NonFatal(e) =>
            if (advanced) progress.set(true)
            if (System.nanoTime() - lastContact >= TimeUnit.MILLISECONDS.toNanos(batch.leaseMs)) {
              worker.shutdown()
              sc.cancelAllJobs()
              sc.stop()
            }
            System.err.println(s"HA PULSE_FAILED term=${owner.term} cause=${e.getClass.getName}")
        }
      }
    }
  }, 0, interval, TimeUnit.MILLISECONDS)

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
    if (event.taskInfo.successful) progress.set(true)
  override def onJobStart(event: SparkListenerJobStart): Unit = progress.set(true)
  override def onStageCompleted(event: SparkListenerStageCompleted): Unit = progress.set(true)
  override def close(): Unit = {
    worker.shutdownNow()
    sc.removeSparkListener(this)
  }
}

object Supervisor {
  private val launches = Set("run", "allow-replay", "retry-read", "reconcile")

  def main(args: Array[String]): Unit = {
    require(args.length == 3, "Usage: bin/ha run|status|metrics|cancel|allow-replay|retry-read|reconcile|gc|gc-dry-run RUN_ID JOB.properties")
    val batch = new Batch(args(2), args(1))
    val result = try command(batch, args(0), args(2)) finally batch.db.close()
    if (result != 0) sys.exit(result)
  }

  private def command(batch: Batch, action: String, config: String): Int = {
    val db = batch.db
    if (action != "run") db.verify(batch.hash)
    require(action != "run" || !batch.kubernetes, "Use bin/ha pod for Kubernetes jobs")
    if (launches(action) && !batch.kubernetes) batch.sparkConf
    action match {
      case "run" => db.init(batch.hash)
      case "cancel" => db.cancel()
      case "reconcile" => db.reconcile()
      case "allow-replay" | "retry-read" => db.allowReplay(restore = action == "retry-read")
      case "status" | "metrics" => ()
      case "gc" | "gc-dry-run" => Storage.clean(batch, dryRun = action == "gc-dry-run")
      case _ => throw new IllegalArgumentException("Unknown command")
    }
    if (launches(action) && batch.kubernetes) return 0
    if (launches(action)) supervise(batch, config)
    val status = db.status
    val history = db.history
    if (action == "metrics") {
      val label = s"""run="${batch.id}""""
      println(s"""spark_ha_run_state{$label,state="${status.state}"} 1""")
      println(s"spark_ha_attempts_total{$label} ${status.term}")
      println(s"spark_ha_maps_sealed_total{$label} ${history.map(_.produced).sum}")
      println(s"spark_ha_maps_reused_total{$label} ${history.map(_.reused).sum}")
      println(s"spark_ha_checkpoint_bytes_total{$label} ${history.map(_.storedBytes).sum}")
      history.lastOption.foreach { a =>
        println(s"spark_ha_last_heartbeat_seconds{$label} ${a.heartbeat / 1000}")
        println(s"spark_ha_last_progress_seconds{$label} ${a.progress / 1000}")
      }
    } else {
      println(s"HA RUN id=${batch.id} state=${status.state} term=${status.term}")
      history.foreach(a => println(s"HA ATTEMPT ${Codec.encode(a)}"))
      batch.steps.foreach { step =>
        db.read(s"output/$step").foreach(value => println(s"HA OUTPUT $step $value"))
      }
    }
    // Distinguish durable terminal outcomes from a transient supervisor failure.
    if (launches(action) && status.state != "SUCCEEDED") 20 else 0
  }

  private def supervise(batch: Batch, config: String): Unit = {
    val db = batch.db
    while (Set("READY", "RUNNING").contains(db.status.state)) {
      db.claim(batch.leaseMs, batch.maxAttempts) match {
        case None => if (db.status.state == "RUNNING") Thread.sleep(batch.leaseMs / 5)
        case Some(owner) =>
          try launch(batch, config, owner)
          catch {
            case _: Fenced => System.err.println(s"HA FENCED term=${owner.term}")
          }
          if (db.status.state == "READY")
            Thread.sleep(math.min(10000L, 250L << math.min(6, owner.term.toInt - 1)))
      }
    }
  }

  private def launch(batch: Batch, config: String, owner: Owner): Unit = {
    val scratch = Files.createTempDirectory(s"batch-ha-${owner.term}-")
    try runChild(batch, config, owner, scratch.toString)
    finally {
      try org.apache.spark.util.Utils.deleteRecursively(scratch.toFile)
      catch {
        case NonFatal(e) =>
          System.err.println(s"HA CLEANUP_FAILED path=$scratch cause=${e.getClass.getName}")
      }
    }
  }

  private def runChild(batch: Batch, config: String, owner: Owner, scratch: String): Unit = {
    val child = new ProcessBuilder(new File(sys.props("java.home"), "bin/java").getPath,
      s"-Djava.io.tmpdir=$scratch", s"-Dcomet.native.workdir=$scratch",
      "@" + sys.props("ha.java.options"), "-Xmx" + batch.options.getOrElse("spark.driver.memory", "1g"),
      "-cp", sys.props("java.class.path"), classOf[Batch].getPackage.getName + ".Driver",
      batch.id, config, owner.term.toString)
    child.environment().put("HA_OWNER", owner.token)
    val db = batch.db
    val lease = new LeaseMonitor(batch.leaseMs, System.nanoTime())
    lease.renew(db.renew(owner, batch.leaseMs))
    val process = try child.inheritIO().start() catch {
      case NonFatal(e) =>
        db.retry(owner, "launch_error")
        throw e
    }
    println(s"HA START term=${owner.term} pid=${process.pid()}")
    try {
      while (!process.waitFor(batch.leaseMs / 4, TimeUnit.MILLISECONDS)) {
        lease.renew(db.monitor(owner, batch.leaseMs, batch.limits)) match {
          case None =>
          case Some(reason) =>
            System.err.println(s"HA REVOKED term=${owner.term} reason=$reason")
            return
        }
      }
      if (db.status.state == "RUNNING") db.retry(owner, s"exit_${process.exitValue()}")
    } catch {
      case _: java.util.concurrent.TimeoutException =>
        System.err.println(s"HA RENEWAL_TIMEOUT term=${owner.term}")
      case _: Fenced =>
        if (db.status.state == "SUCCEEDED") process.waitFor(15, TimeUnit.SECONDS)
    } finally {
      if (process.isAlive) {
        process.destroyForcibly()
        process.waitFor(10, TimeUnit.SECONDS)
      }
    }
  }
}
