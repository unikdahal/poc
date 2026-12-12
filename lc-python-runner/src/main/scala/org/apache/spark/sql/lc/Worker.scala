package org.apache.spark.sql.lc

import java.io._
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{ScheduledThreadPoolExecutor, TimeUnit}

import org.apache.comet.shaded.arrow.vector.VectorSchemaRoot
import org.apache.comet.shaded.arrow.vector.ipc.ArrowStreamWriter
import org.apache.spark.TaskContext

private[lc] object Worker {
  // A host setting read once by the executor. Neither SQL text nor a SET can choose a launcher.
  private val launcher = sys.env.getOrElse("LC_LAUNCHER", "/opt/lc/launch.py")
  private[lc] val maxResultBytes = {
    val limit = sys.env.get("LC_MAX_RESULT_BYTES").map(_.toLong).getOrElse(256L << 20)
    require(limit > 0, "LC_MAX_RESULT_BYTES must be positive")
    limit
  }
  private val monitor = new ScheduledThreadPoolExecutor(1, (r: Runnable) => {
    val t = new Thread(r, "lc-cancellation")
    t.setDaemon(true)
    t
  })
  monitor.setRemoveOnCancelPolicy(true)
  private val active = java.util.concurrent.ConcurrentHashMap.newKeySet[ProcessHandle]()
  private[lc] def activeCount: Int = active.size()
  sys.addShutdownHook { active.forEach(p => p.destroyForcibly()) }
}

/** One synchronous request in flight. The watchdog never flushes or reads protocol data. */
private[lc] final class Worker(binding: Binding, context: TaskContext) extends AutoCloseable {
  import Worker._

  private val process = {
    val builder = new ProcessBuilder(launcher, binding.spec.image, binding.tenant)
    builder.environment().put("LC_OWNER_PID", ProcessHandle.current().pid().toString)
    builder.start()
  }
  private val handle = process.toHandle
  active.add(handle)
  private val output = new BufferedOutputStream(process.getOutputStream, 65536)
  val input = new DataInputStream(new BufferedInputStream(process.getInputStream, 65536))
  private val started = System.nanoTime()
  @volatile private var reason = ""
  private val watch = monitor.scheduleWithFixedDelay(new Runnable {
    override def run(): Unit = {
      if (context != null && context.isInterrupted()) reason = "task cancelled"
      else if (System.nanoTime() - started > TimeUnit.MINUTES.toNanos(5)) reason = "worker timeout"
      if (reason.nonEmpty) handle.destroyForcibly()
    }
  }, 100, 100, TimeUnit.MILLISECONDS)

  // Drain even after reaching the cap. A noisy guest must never fill the stderr pipe.
  private val tail = new Array[Byte](16384)
  private var total = 0L
  private val drainer = new Thread("lc-worker-stderr") {
    override def run(): Unit = {
      val bytes = new Array[Byte](8192)
      val err = process.getErrorStream
      try {
        var n = err.read(bytes)
        while (n >= 0) {
          tail.synchronized {
            val offset = (total % tail.length).toInt
            val first = math.min(tail.length - offset, n)
            System.arraycopy(bytes, 0, tail, offset, first)
            System.arraycopy(bytes, first, tail, 0, n - first)
            total += n
            if (total > 1024 * 1024) {
              reason = "worker exceeded diagnostic byte limit"
              handle.destroyForcibly()
            }
          }
          n = err.read(bytes)
        }
      } catch { case _: IOException => () }
    }
  }
  drainer.setDaemon(true)
  drainer.start()

  def start(): Unit = {
    // Qualified names are identifiers validated by Registry. Schema JSON is Spark-generated.
    val header = s"""{"v":1,"name":"${binding.name}","summary":${binding.spec.summary},"output":${binding.spec.output.json}}"""
    output.write((header + "\n").getBytes(UTF_8))
    output.flush()
  }

  def command(byte: Char): Unit = { output.write(byte); output.flush() }

  def send(root: VectorSchemaRoot): Long = {
    output.write('B')
    // An IPC EOS delimits each chunk. close() must not close the task's pipe.
    val stream = new FilterOutputStream(output) {
      override def write(bytes: Array[Byte], off: Int, len: Int): Unit = out.write(bytes, off, len)
      override def close(): Unit = flush()
    }
    val writer = new ArrowStreamWriter(root, null, stream)
    try { writer.start(); writer.writeBatch(); writer.end() } finally writer.close()
    if (binding.spec.summary && input.readUnsignedByte() != '+') throw new IOException("Invalid group ACK")
    writer.bytesWritten()
  }

  def finish(): Unit = {
    command('Q')
    if (!process.waitFor(10, TimeUnit.SECONDS) || process.exitValue() != 0)
      throw new IOException("Worker failed on shutdown")
    close()
  }

  def failure(cause: Throwable): IOException = {
    // Allow a failed launcher to report its status and drain diagnostics.
    if (!process.waitFor(2, TimeUnit.SECONDS)) handle.destroyForcibly()
    drainer.join(1200)
    // Shared Spark event logs may be visible outside this tenant.
    val logs = if (!sys.env.get("LC_DIAGNOSTIC_TAIL").contains("1")) {
      "Guest diagnostics hidden by executor policy"
    } else tail.synchronized {
      val n = math.min(total, tail.length).toInt
      val offset = ((total - n) % tail.length).toInt
      val bytes = (tail ++ tail).slice(offset, offset + n)
      new String(bytes, UTF_8).replaceAll("[\\p{Cntrl}&&[^\\n\\t]]", "?")
    }
    val status = if (process.isAlive) "terminated" else process.exitValue().toString
    val detail = Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName)
    new IOException(s"lc_python_runner ${binding.name} exit=$status $reason $detail\n$logs", cause)
  }

  override def close(): Unit = {
    watch.cancel(false)
    active.remove(handle)
    if (handle.isAlive) handle.destroyForcibly()
    input.close()
    // ProcessPipeOutputStream is closed by the JVM reaper. Never flush a stuck writer on cancel.
  }
}
