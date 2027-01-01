package org.apache.spark.sql.ha

import java.util.ArrayList
import java.util.concurrent.TimeUnit

import org.apache.celeborn.client.{RetainedTaskClient, ShuffleClientImpl}
import org.apache.celeborn.common.identity.UserIdentifier
import org.apache.celeborn.common.protocol.PartitionLocation
import org.apache.spark.SparkConf

/** Exercise real SASL clients and worker files independently of Spark job duration.
  * The backing master uses a 12 s timeout. Only the replacement keeps heartbeating. */
object RetainedLeaseIT {
  def main(args: Array[String]): Unit = {
    val conf = new SparkConf(false).setMaster("local[1]")
      .set("spark.celeborn.master.endpoints", "127.0.0.1:" + args(0))
      .set("spark.celeborn.auth.enabled", "true")
      .set("spark.celeborn.client.application.heartbeatInterval", "1s")
      .set("spark.celeborn.masterClient.rpc.askTimeout", "8s")
      .set("spark.celeborn.masterClient.maxRetries", "1")
      .set("spark.celeborn.client.shuffle.compression.codec", "NONE")
    val key = KeyRef.admit(sys.env("HA_KEY_FILE"))
    val active = "ha" + "a" * 32
    val idle = "ha" + "b" * 32
    val payload = Array.tabulate[Byte](4096)(_.toByte)
    var elected: ArrayList[PartitionLocation] = null
    def produce(run: String): (String, ArrayList[PartitionLocation]) = {
      val manager = new DriverShuffle(run, 1, conf, key)
      try {
        val endpoint = manager.writer()
        // Exercise the remote executor path, including authenticated manager
        // RPC and worker writes. The replacement below uses local dispatch.
        val client = new ShuffleClientImpl(endpoint.app, Batch.clientSettings(conf),
          UserIdentifier(endpoint.tenant, endpoint.user), key.unwrap(endpoint.app, endpoint.wrapped))
        try {
          client.setupLifecycleManagerRef(endpoint.host, endpoint.port)
          client.getPartitionLocation(1, 1, 1)
          try {
            require(client.pushData(1, 0, 0, 0, payload, 0, payload.length, 1, 1) > 0)
            client.mapperEnd(1, 0, 0, 1, 1)
          } finally client.cleanup(1, 0, 0)
          val files = client.updateFileGroup(1, 0)
          require(files.mapAttempts.sameElements(Array(0)))
          val locations = new ArrayList[PartitionLocation](files.partitionGroups.get(0))
          require(!locations.isEmpty)
          if (run == active) {
            require(endpoint.schedulerWinners)
            val route = endpoint.singleRoute(2, 2)
            val routed = new RetainedTaskClient(endpoint.app, Batch.clientSettings(conf),
              UserIdentifier(endpoint.tenant, endpoint.user), key.unwrap(endpoint.app, endpoint.wrapped),
              endpoint.host, endpoint.port)
            try {
              route.install(endpoint, 2, 2, routed)
              def push(attempt: Int, data: Array[Byte]): Unit = try {
                require(routed.pushData(2, 0, attempt, 0, data, 0, data.length, 2, 1) > 0)
                routed.drainRetainedAttempt(2, 0, attempt)
              } finally routed.cleanup(2, 0, attempt)
              // Both writes arrive, then Spark discards the first attempt.
              push(5, Array.fill[Byte](4096)(77))
              require(!routed.managerOpened, "Unexpected executor control connection")
              // A missing route still resolves the authenticated manager.
              routed.cleanupShuffle(2)
              push(6, payload)
              require(routed.managerOpened, "Missing authenticated fallback")
              routed.drainRetainedAttempt(2, 1, 7)
            } finally routed.shutdown()
            def reject(ids: Array[Int]): Unit = try {
              manager.elect(endpoint, 2, ids)
              throw new AssertionError("Invalid mapper election accepted")
            } catch { case _: IllegalArgumentException => () }
            reject(Array(5))
            reject(Array(5, -1))
            manager.elect(endpoint, 2, Array(6, 7))
            val groups = client.updateFileGroup(2, 0)
            require(groups.mapAttempts.sameElements(Array(6, 7)))
            reject(Array(5, 7))
            elected = new ArrayList[PartitionLocation](groups.partitionGroups.get(0))
          }
          endpoint.app -> locations
        } finally client.shutdown()
      } finally manager.close()
    }

    val (other, foreign) = produce(idle)
    val (producer, locations) = produce(active)
    val replacement = new DriverShuffle(active, 2, conf, key)
    try {
      val reader = replacement.writer().client.asInstanceOf[ShuffleClientImpl]
      val start = System.nanoTime()
      def read(owner: String, files: ArrayList[PartitionLocation]): Array[Byte] =
        RunStore.use(reader.readRetainedPartition(owner, 1, 0, 0, 0L,
          new ArrayList[PartitionLocation](files), Array(0), CelebornIO.noMetrics))(_.readAllBytes())
      require(read(producer, locations).sameElements(payload))
      val recovered = RunStore.use(reader.readRetainedPartition(producer, 2, 0, 0, 0L,
        elected, Array(6, 7), CelebornIO.noMetrics))(_.readAllBytes())
      require(recovered.sameElements(payload), "A discarded mapper attempt leaked into recovery")
      println("HA SCHEDULER_WINNERS_PASSED")
      try {
        read(other, foreign)
        throw new AssertionError("Retained client accepted another run")
      } catch { case _: SecurityException => () }

      // Even a valid old credential must fail a new producer handshake.
      val stale = new DriverShuffle(active, 1, conf, key)
      try {
        stale.writer()
        throw new AssertionError("Master admitted an older term")
      } catch {
        case e: IllegalArgumentException if e.getMessage.contains("Retained heartbeat rejected") =>
          println("HA STALE_HEARTBEAT_REJECTED")
      } finally stale.close()
      val remaining = TimeUnit.SECONDS.toNanos(27) - (System.nanoTime() - start)
      if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining)
      require(read(producer, locations).sameElements(payload))
      println(s"HA RENEWED producer=$producer idle=$other")
    } finally replacement.close()
  }
}
