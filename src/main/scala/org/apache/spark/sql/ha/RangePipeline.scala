package org.apache.spark.sql.ha

import java.util.concurrent.{ArrayBlockingQueue, Callable, ExecutorCompletionService, ExecutionException, RejectedExecutionException, Semaphore, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.LongAdder

import org.apache.spark.sql.SparkSession
import org.apache.spark.util.ThreadUtils

/** Bound live map jobs across operations. Only sealed ranges escape
  * this pipeline. Drain admitted work on failure before releasing the scope. */
private[ha] final class RangePipeline(policy: RecoveryPolicy) {
  private val producers = new Semaphore(policy.concurrency, true)

  private def permit[A](slots: Semaphore)(work: => A): A = {
    slots.acquire()
    try work finally slots.release()
  }
  def produce[A](work: => A): A = permit(producers)(RangePipeline.maps.run(work))

  def run[A](starts: Range, session: SparkSession)(work: Int => A): Vector[A] = {
    val limit = policy.concurrency
    if (limit == 1 || starts.size <= 1) return starts.iterator.map(work).toVector
    val jobs = new ExecutorCompletionService[(Int, A)](RangePipeline.workers)
    val sc = session.sparkContext
    val props = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
    val results = scala.collection.mutable.Map.empty[Int, A]
    val remaining = starts.iterator
    var failure: Throwable = null
    var active = 0
    var interrupted = false
    def failed(e: Throwable): Unit = {
      if (failure == null) failure = e
      else if (failure ne e) failure.addSuppressed(e)
    }
    while (active > 0 || (failure == null && remaining.hasNext)) {
      while (failure == null && active < limit && remaining.hasNext) {
        val first = remaining.next()
        try {
          jobs.submit(new Callable[(Int, A)] {
            def call(): (Int, A) = {
              val old = sc.getLocalProperties
              sc.setLocalProperties(props.clone().asInstanceOf[java.util.Properties])
              try session.withActive(first -> work(first))
              finally sc.setLocalProperties(old)
            }
          })
          active += 1
        } catch {
          case e: RejectedExecutionException => failed(e)
        }
      }
      if (active > 0) try {
        val finished = jobs.take()
        active -= 1
        val (first, result) = finished.get()
        results.put(first, result)
      } catch {
        case e: InterruptedException =>
          interrupted = true
          failed(e)
        case e: ExecutionException => failed(e.getCause)
      }
    }
    if (interrupted) Thread.currentThread().interrupt()
    if (failure != null) throw failure
    starts.iterator.map(results).toVector
  }
}

private[ha] object RangePipeline {
  // Spark applications on this classloader share hard ceilings, including AQE
  // stages running concurrently and single-range jobs on the calling thread.
  private val workers = new ThreadPoolExecutor(64, 64, 60L, TimeUnit.SECONDS,
    new ArrayBlockingQueue[Runnable](256, true), ThreadUtils.namedThreadFactory("ha-range"))
  workers.allowCoreThreadTimeOut(true)
  private val MapSlots = 16
  private val maps = new Capacity("produce", MapSlots)
  // A producer holds a map permit until the registration RPC also drains.
  // Never use the range or AQE pools for work they might themselves await.
  private val registrations = new ThreadPoolExecutor(MapSlots, MapSlots, 60L, TimeUnit.SECONDS,
    new ArrayBlockingQueue[Runnable](MapSlots), ThreadUtils.namedThreadFactory("ha-registration"))
  registrations.allowCoreThreadTimeOut(true)

  final class Registration private[RangePipeline] (pending: java.util.concurrent.Future[Unit])
      extends AutoCloseable {
    // The normal exit observes the RPC outcome before commit. On cancellation
    // the scope also joins submissions that never reached a producer.
    def drain(): Unit = {
      try com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly(pending)
      catch { case _: ExecutionException => () }
    }
    override def close(): Unit = {
      try com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly(pending)
      catch {
        case failed: ExecutionException => failed.getCause match {
          case interrupted: InterruptedException =>
            throw new IllegalStateException("Registration worker interrupted", interrupted)
          case cause => throw cause
        }
      }
    }
    def during[A](produce: => A): A = {
      val value = RunStore.use(this)(_ => produce)
      if (Thread.currentThread().isInterrupted) throw new InterruptedException()
      value
    }
  }

  private def start(register: => Unit): Registration = {
    val loader = Thread.currentThread().getContextClassLoader
    new Registration(registrations.submit(new Callable[Unit] {
      override def call(): Unit = {
        val thread = Thread.currentThread()
        val previous = thread.getContextClassLoader
        try {
          thread.setContextClassLoader(loader)
          register
        } finally thread.setContextClassLoader(previous)
      }
    }))
  }

  // At most four early calls in the same bounded pool. Leave room for all
  // sixteen demand registrations even when the first four RPCs stall.
  private val early = new Semaphore(4)
  def prefetch(register: => Unit): Option[Registration] = {
    if (!early.tryAcquire()) return None
    try Some(start(try register finally early.release()))
    catch {
      case _: RejectedExecutionException => early.release(); None
      case failure: Throwable => early.release(); throw failure
    }
  }

  /** A native writer may start scanning while its first executor-side client
    * authenticates. Awaiting the future publishes the binding to the calling
    * thread. Even a map failing before its first push joins the handshake
    * before Spark can run its task completion listeners.
    */
  private[ha] def prepare[A, B](create: => A)(run: (() => A) => B): B = {
    val result = new java.util.concurrent.atomic.AtomicReference[A]()
    prefetch(result.set(create)) match {
      case Some(call) => call.during(run(() => { call.close(); result.get() }))
      case None =>
        val binding = create
        run(() => binding)
    }
  }

  private[ha] def registered[A](overlap: Boolean)(register: => Unit)(produce: => A): A = {
    if (overlap) start(register).during(produce)
    else {
      register
      produce
    }
  }

  private final class Capacity(name: String, max: Int) {
    private val slots = new Semaphore(max, true)
    private val elapsed = new LongAdder()
    private val completed = new LongAdder()
    private val failures = new LongAdder()
    def run[A](body: => A): A = {
      slots.acquire()
      val start = System.nanoTime()
      try {
        val result = body
        completed.increment()
        result
      } catch {
        case e: Throwable =>
          failures.increment()
          throw e
      } finally {
        elapsed.add(System.nanoTime() - start)
        slots.release()
      }
    }
    def metrics: String =
      s"""spark_ha_${name}_active ${max - slots.availablePermits()}
         |spark_ha_${name}_completed_total ${completed.sum()}
         |spark_ha_${name}_failures_total ${failures.sum()}
         |spark_ha_${name}_seconds_total ${elapsed.sum() / 1e9}
         |""".stripMargin
  }

  def metrics: String = maps.metrics +
    s"spark_ha_queued_ranges ${workers.getQueue.size()}\n"
}
