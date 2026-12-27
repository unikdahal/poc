package org.apache.spark.sql.ha

import java.io.IOException
import java.sql.SQLTransientConnectionException
import java.util.concurrent.{ThreadLocalRandom, TimeUnit}
import scala.collection.JavaConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_OPERATION_HANDLE_KEY
import org.apache.kyuubi.shaded.hive.service.rpc.thrift._
import org.apache.kyuubi.shaded.thrift.transport.TTransportException

/** One exclusively leased, already authenticated TCLIService session. The
  * provider resolves the current engine on every open. close must dispose of
  * the session and any outstanding operations, even on transport failure. */
trait KyuubiBinding extends AutoCloseable {
  def tenant: String
  def principal: String
  def client: TCLIService.Iface
  def session: TSessionHandle
}

/** Durable Flight frontend without a SparkContext. Thrift carries control
  * only. The trusted gateway reads the winning encrypted Arrow pages directly.
  * Never fall back to execution in the gateway or use a new request ID.
  */
final class KyuubiFlightOperations(hadoop: Configuration, store: String => RunStore, key: KeyRef,
    root: String, release: String, options: Map[String, String],
    open: OperationId => KyuubiBinding, retries: Int = 4, timeoutSeconds: Int = 120)
    extends DurableOperations(hadoop, store, key, root, release, options) {
  require(retries >= 0 && retries <= 12 && timeoutSeconds >= 1 && timeoutSeconds <= 86400)

  private def execute(id: OperationId, sql: String, seconds: Long): Unit =
    RunStore.use(open(id)) { binding =>
      require(binding.principal == id.principal && binding.tenant == id.tenant,
        "Unexpected engine session identity")
      val request = new TExecuteStatementReq(binding.session, sql)
      request.setRunAsync(false)
      request.setQueryTimeout(seconds)
      request.setConfOverlay(Map(KYUUBI_OPERATION_HANDLE_KEY -> id.handle.toString).asJava)
      val response = binding.client.ExecuteStatement(request)
      require(response.isSetOperationHandle &&
        (response.getStatus.getStatusCode == TStatusCode.SUCCESS_STATUS ||
          response.getStatus.getStatusCode == TStatusCode.SUCCESS_WITH_INFO_STATUS),
        "Kyuubi execution failed")
      // Never use FetchResults here. The published manifest is the single
      // authority for row order, batch boundaries and the acknowledged offset.
      binding.client.CloseOperation(new TCloseOperationReq(response.getOperationHandle))
      ()
    }

  private[ha] def submit(id: OperationId, sql: String): (ArrowResult, Int) =
    KyuubiFlightOperations.admission.run(id.tenant) {
      require(sql.trim.nonEmpty && sql.length <= 1024 * 1024)
      val bytes = sql.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      require(bytes.length <= 1024 * 1024 && new String(bytes, java.nio.charset.StandardCharsets.UTF_8) == sql)
      val digest = requestHash(id, sql, durable = true)
      val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds.toLong)
      def remaining: Long = deadline - System.nanoTime()
      def unavailable(): Nothing =
        throw new SQLTransientConnectionException("No available Kyuubi engine", "08001")
      var attempt = 0
      var done = withStore(id)(_.published(digest))
      while (!done) {
        if (remaining <= 0 || attempt > retries) unavailable()
        try {
          execute(id, sql, math.max(1L, TimeUnit.NANOSECONDS.toSeconds(remaining)))
          // Check the request again. A proxy must not silently replace the
          // stable operation handle, the statement, or the caller's policy.
          require(withStore(id)(_.published(digest)), "Missing Kyuubi publication")
          done = true
        } catch {
          case _: TTransportException | _: IOException | _: SQLTransientConnectionException =>
            // The engine may have committed before the reply or close was lost.
            done = withStore(id)(_.published(digest))
            if (!done) {
              if (attempt >= retries || remaining <= 0) unavailable()
              val upper = math.min(2000L, 200L << attempt)
              val delay = ThreadLocalRandom.current().nextLong(upper / 2, upper + 1)
              TimeUnit.NANOSECONDS.sleep(math.min(remaining, TimeUnit.MILLISECONDS.toNanos(delay)))
              attempt += 1
            }
        }
      }
      delivery(id)
    }
}

private[ha] object KyuubiFlightOperations {
  private val admission = new EngineAdmission(16, 4, 64, 2000L)
}
