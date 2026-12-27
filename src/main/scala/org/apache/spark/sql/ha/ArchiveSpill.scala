package org.apache.spark.sql.ha

import java.util.UUID
import java.util.concurrent.{ArrayBlockingQueue, RejectedExecutionException, ThreadPoolExecutor, TimeUnit}

import org.apache.spark.SparkEnv
import org.apache.spark.rpc.{RpcAddress, RpcCallContext, RpcEnv, ThreadSafeRpcEndpoint}
import org.apache.spark.util.ThreadUtils
import scala.util.control.NonFatal

/** The driver can finish a direct archive without contacting Celeborn. Only
  * overflow tasks need a live writer. The short-lived endpoint is scoped to
  * one DriverShuffle and uses the existing Spark RPC transport and identity.
  * The driver chooses the app and endpoint. The request cannot supply either
  * a connection target or a shuffle ID. No data or key crosses this RPC. */
private[ha] final class ArchiveSpill(open: () => Endpoint) extends AutoCloseable {
  import ArchiveSpill._

  private val env = SparkEnv.get.rpcEnv
  private val ticket = SpillTicket(env.address, "ha-spill-" + UUID.randomUUID(), UUID.randomUUID())
  @volatile private var closed = false
  private val loader = Thread.currentThread().getContextClassLoader
  private val ref = env.setupEndpoint(ticket.name, new ThreadSafeRpcEndpoint {
    override val rpcEnv: RpcEnv = env
    override def receiveAndReply(ctx: RpcCallContext): PartialFunction[Any, Unit] = {
      case SpillRequest(token) if !closed && token == ticket.token =>
        // Never initialize a manager, wait on a different RPC or acquire a
        // driver lock on a Spark dispatcher thread.
        try starts.execute(new Runnable {
          override def run(): Unit = {
            val thread = Thread.currentThread()
            val previous = thread.getContextClassLoader
            try {
              thread.setContextClassLoader(loader)
              require(!closed)
              val ep = open()
              require(!closed)
              ctx.reply((ep.app, ep.host, ep.port, ep.tenant, ep.user))
            } catch {
              case NonFatal(_) => ctx.sendFailure(new IllegalStateException("Spill writer unavailable"))
            } finally thread.setContextClassLoader(previous)
          }
        }) catch {
          case _: RejectedExecutionException =>
            ctx.sendFailure(new IllegalStateException("Spill writer capacity exhausted"))
        }
      case _ => ctx.sendFailure(new IllegalArgumentException("Invalid spill request"))
    }
  })

  def handle: SpillTicket = ticket
  override def close(): Unit = {
    closed = true
    env.stop(ref)
  }
}

private[ha] object ArchiveSpill {
  private val starts = new ThreadPoolExecutor(8, 8, 30L, TimeUnit.SECONDS,
    new ArrayBlockingQueue[Runnable](256), ThreadUtils.namedThreadFactory("ha-spill"))
  starts.allowCoreThreadTimeOut(true)
}

private[ha] final case class SpillRequest(token: UUID) {
  override def toString: String = "SpillRequest(<redacted>)"
}

private[ha] final case class SpillTicket(address: RpcAddress, name: String, token: UUID) {
  override def toString: String = "SpillTicket(<redacted>)"
  def resolve(expected: Endpoint): Endpoint = {
    val ref = SparkEnv.get.rpcEnv.setupEndpointRef(address, name)
    val (app, host, port, tenant, user) = ref.askSync[(String, String, Int, String, String)](SpillRequest(token))
    require(app == expected.app && host.nonEmpty && port > 0, "Foreign spill response")
    Endpoint(app, host, port, tenant, user, expected.key)
  }
}
