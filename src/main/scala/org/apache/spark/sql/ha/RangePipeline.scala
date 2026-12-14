package org.apache.spark.sql.ha

import java.util.concurrent.{Callable, ExecutorCompletionService, ExecutionException, Semaphore}

import org.apache.spark.sql.SparkSession
import org.apache.spark.util.ThreadUtils

/** Bound live map jobs and archive jobs independently. Only sealed ranges escape
  * this pipeline. Drain admitted work on failure before releasing the scope. */
private[ha] final class RangePipeline(policy: RecoveryPolicy) {
  private val producers = new Semaphore(policy.concurrency, true)
  private val archives = new Semaphore(policy.archives, true)

  private def permit[A](slots: Semaphore)(work: => A): A = {
    slots.acquire()
    try work finally slots.release()
  }
  def produce[A](work: => A): A = permit(producers)(work)
  def archive[A](work: => A): A = permit(archives)(work)

  def run[A](starts: Range, session: SparkSession)(work: Int => A): Vector[A] = {
    val limit = policy.concurrency + (if (policy.async) policy.archives else 0)
    if (limit == 1 || starts.size <= 1) return starts.iterator.map(work).toVector
    val jobs = new ExecutorCompletionService[(Int, A)](RangePipeline.workers)
    val sc = session.sparkContext
    val props = sc.getLocalProperties.clone().asInstanceOf[java.util.Properties]
    val results = scala.collection.mutable.Map.empty[Int, A]
    val remaining = starts.iterator
    var failure: Throwable = null
    var active = 0
    while (active > 0 || (failure == null && remaining.hasNext)) {
      while (failure == null && active < limit && remaining.hasNext) {
        val first = remaining.next()
        jobs.submit(new Callable[(Int, A)] {
          def call(): (Int, A) = {
            val old = sc.getLocalProperties
            sc.setLocalProperties(props.clone().asInstanceOf[java.util.Properties])
            try session.withActive(first -> work(first))
            finally sc.setLocalProperties(old)
          }
        })
        active += 1
      }
      try {
        val (first, result) = jobs.take().get()
        results.put(first, result)
      } catch {
        case e: ExecutionException =>
          if (failure == null) failure = e.getCause
          else if (failure ne e.getCause) failure.addSuppressed(e.getCause)
      }
      active -= 1
    }
    if (failure != null) throw failure
    starts.iterator.map(results).toVector
  }
}

private[ha] object RangePipeline {
  private val workers = ThreadUtils.newDaemonFixedThreadPool(64, "ha-range")
}
