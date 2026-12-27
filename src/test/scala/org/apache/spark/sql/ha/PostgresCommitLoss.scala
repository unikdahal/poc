package org.apache.spark.sql.ha

import java.io.{DataInputStream, DataOutputStream}
import java.net.{InetAddress, ServerSocket, Socket, URI}
import java.nio.charset.StandardCharsets.US_ASCII
import java.sql.SQLException
import java.util.Properties
import java.util.concurrent.{Callable, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Try
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}

/** Drop the wire acknowledgement only after PostgreSQL emits CommandComplete(COMMIT).
  * The disposable local server uses SCRAM. The relay never records packet contents. */
private[ha] object PostgresCommitLoss {
  def apply(url: String, props: Properties, id: String, state: String = "RUNNING")(publish: RunStore => Unit): Unit = {
    val endpoint = new URI(url.stripPrefix("jdbc:"))
    require(endpoint.getHost == "127.0.0.1")
    val loop = InetAddress.getByName("127.0.0.1")
    val listen = new ServerSocket(0, 1, loop)
    val workers = Executors.newFixedThreadPool(2)
    val armed = new AtomicBoolean(false)
    val dropped = workers.submit(new Callable[Boolean] {
      override def call(): Boolean = RunStore.use(listen.accept()) { client =>
        listen.close()
        RunStore.use(new Socket(loop, endpoint.getPort)) { server =>
          server.setSoTimeout(15000)
          workers.submit(new Runnable {
            override def run(): Unit = {
              client.getInputStream.transferTo(server.getOutputStream)
              ()
            }
          })
          val input = new DataInputStream(server.getInputStream)
          val out = new DataOutputStream(client.getOutputStream)
          val tag = "COMMIT\u0000".getBytes(US_ASCII)
          var discard = false
          while (!discard) {
            val kind = input.readUnsignedByte()
            val length = input.readInt()
            require(length >= 4 && length <= 1024 * 1024)
            val payload = new Array[Byte](length - 4)
            input.readFully(payload)
            discard = armed.get() && kind == 'C' && java.util.Arrays.equals(payload, tag)
            if (!discard) {
              out.writeByte(kind)
              out.writeInt(length)
              out.write(payload)
              out.flush()
            }
          }
          discard
        }
      }
    })
    try {
      val config = new HikariConfig()
      config.setJdbcUrl(s"jdbc:postgresql://127.0.0.1:${listen.getLocalPort}/postgres?sslmode=disable&gssEncMode=disable&socketTimeout=15")
      config.setDataSourceProperties(props)
      config.setMaximumPoolSize(1)
      config.setMinimumIdle(0)
      // A startup checkout with minimumIdle=0 would discard the relay's only socket.
      config.setInitializationFailTimeout(-1)
      config.setConnectionTimeout(5000)
      RunStore.use(new HikariDataSource(config)) { pool =>
        val db = new RunStore(url, id, props, Some(pool))
        try {
          require(db.status.state == state)
          armed.set(true)
          val failure = Try(publish(db)).failed.get
          require(dropped.get(15, TimeUnit.SECONDS))
          require(failure.isInstanceOf[SQLException] &&
            failure.asInstanceOf[SQLException].getSQLState.startsWith("08"))
        } finally db.close()
      }
    } finally {
      listen.close()
      workers.shutdownNow()
    }
  }
}
