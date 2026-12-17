package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit
import scala.util.Try

object PostgresPromotionIT {
  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    val (url, props) = JournalMigrations.settings
    require(url.startsWith("jdbc:postgresql://127.0.0.1:"))
    val original = new RunStore(url, "promotion", props)
    val replacement = new RunStore(url, "promotion", props)
    val hash = Digest("promotion-test")
    val key = "seal/" + hash + "/0"
    try {
      val owner = original.admit(hash, 60000, 3).get
      val app = original.status.application
      original.seal(owner, key, "sealed", 8, 8192)
      Files.createFile(root.resolve("sealed"))
      val start = System.nanoTime()
      while (!Files.exists(root.resolve("promoted"))) {
        require(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(45))
        Thread.sleep(30)
      }
      // The first checkout may return a socket to the dead writer. Exercise the
      // actual lease monitor and PGJDBC selection path with the old pool alive.
      new LeaseMonitor(60000, start).renew(original.renew(owner, 3000))
      require(replacement.status.application == app && replacement.read(key).contains("sealed"))
      require(replacement.claim(3000, 3).isEmpty)
      Thread.sleep(3100)
      val successor = replacement.admit(hash, 30000, 3).get
      require(successor.term == 2 && replacement.history.head.produced == 8)
      require(Try(original.publish(owner, "result", "stale", last = true))
        .failed.get.isInstanceOf[Fenced])
      replacement.publish(successor, "result", "winner", last = true)
      require(original.read("output/result").contains("winner") && original.read(key).contains("sealed"))
      val ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
      println(s"PROMOTION PASSED elapsed_ms=$ms sealed_maps=8 stale_publications=0 term=2")
    } finally {
      replacement.close()
      original.close()
    }
  }
}
