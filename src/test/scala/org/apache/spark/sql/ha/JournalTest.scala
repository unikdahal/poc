package org.apache.spark.sql.ha

import java.nio.file.Files
import java.util.UUID
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.junit.Assert._
import org.junit.Test

class JournalTest {
  private val store = new RunStore(s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1", "run")
  store.init("settings")
  private def claim(): Owner = store.claim(10000, 8).get

  @Test def planPinsAreAtomicAndFenced(): Unit = {
    val first = claim()
    store.record(first, "roots/q", "original")
    assertThrows(classOf[IllegalArgumentException], () =>
      store.recordPlan(first, "q", "cannot-survive", "changed"))
    assertEquals(None, store.read("replay/q"))
    store.recordPlan(first, "q", "identity", "original")
    store.retry(first)
    val second = claim()
    assertThrows(classOf[Fenced], () => store.recordPlan(first, "another", "stale", "roots"))
    assertEquals(None, store.read("roots/another"))
    assertEquals(None, store.read("replay/another"))
    store.recordPlan(second, "q", "identity", "original")
    assertEquals(Some("original"), store.read("roots/q"))
    assertEquals(Some("identity"), store.read("replay/q"))
  }

  @Test def completeMarkerBeforeLostPublication(): Unit = {
    val dir = Files.createTempDirectory("ha-journal")
    val conf = new Configuration()
    val base = dir.resolve(store.status.application)
    def journal(owner: Owner) =
      new OutputJournal(store, owner, "out", base.toString, conf, last = true)
    try {
      val first = claim()
      val abandoned = journal(first).intent("schema")
      Files.createDirectories(java.nio.file.Paths.get(abandoned.path))
      store.retry(first)
      val second = claim()
      assertEquals(None, journal(second).adopt())
      val saved = journal(second).intent("schema")
      val output = Files.createDirectories(java.nio.file.Paths.get(saved.path))
      Files.write(output.resolve("part-0"), Array[Byte](1, 2, 3))
      Files.createFile(output.resolve("_SUCCESS"))
      store.retry(second)
      val third = claim()
      assertThrows(classOf[Fenced], () => journal(second).complete(saved))
      val result = journal(third).adopt().get
      assertEquals(saved.path, result.path)
      assertEquals(2, result.term)
      assertEquals(64, result.manifest.length)
      assertEquals("SUCCEEDED", store.status.state)
      assertEquals(Some(Codec.encode(result)), store.read("output/out"))
      Files.write(output.resolve("part-1"), Array[Byte](1))
      assertNotEquals(result.manifest, Storage.manifest(saved.path, conf))
      assertThrows(classOf[IllegalArgumentException], () => store.retired(60000L))
      assertEquals(store.status.application, store.retired(0))
      def clean(dryRun: Boolean) =
        Storage.cleanOutputs(store, dir.toString, Seq("out"), 0, conf, dryRun)
      val loser = java.nio.file.Paths.get(abandoned.path)
      clean(true)
      assertTrue(Files.exists(loser))
      clean(false)
      assertFalse(Files.exists(loser))
      store.compact(0)
      // A stale writer recreates its losing path after the first sweep.
      Files.createDirectories(loser)
      val unknown = Files.createDirectories(base.resolve("out/3"))
      clean(false)
      assertFalse(Files.exists(loser))
      assertTrue(Files.isDirectory(unknown))
      assertTrue(Files.exists(output.resolve("_SUCCESS")))
    } finally new Path(dir.toUri).getFileSystem(conf).delete(new Path(dir.toUri), true)
  }

  @Test def deadlineRevokesBeforeRetry(): Unit = {
    val never = Deadlines(100000, 100000, 100000, 100000)
    val start = claim()
    assertEquals(Some("launch_timeout"), store.monitor(start, 10000, never.copy(launch = 0)))
    val hung = claim()
    store.pulse(hung, "app", advanced = true)
    assertEquals(None, store.monitor(hung, 10000, never))
    assertEquals(Some("progress_timeout"), store.monitor(hung, 10000, never.copy(progress = 0)))
    assertThrows(classOf[Fenced], () => store.pulse(hung, "app", advanced = true))
    assertThrows(classOf[Fenced], () => store.publish(hung, "out", "stale", last = true))
    val live = claim()
    val key = "seal/" + Digest("exchange") + "/3"
    store.seal(live, key, "archive", 10, 200)
    store.seal(live, key, "archive", 10, 200)
    store.retained(live, 4)
    assertEquals(Set(3), store.sealedStarts(Digest("exchange")))
    assertThrows(classOf[IllegalArgumentException], () => store.retired(0))
    assertTrue(store.invalidate(live, key, Digest("archive"), strict = true))
    assertEquals("REPLAY_BLOCKED", store.status.state)
    store.allowReplay(restore = true)
    assertEquals(Some("archive"), store.read(key))
    val audit = store.history
    assertEquals(Vector("launch_timeout", "progress_timeout", "replay_blocked"), audit.map(_.reason))
    assertEquals(10, audit.last.produced)
    assertEquals(4, audit.last.reused)
    assertEquals(200, audit.last.storedBytes)
  }

  @Test def rejectOverlappingDirectories(): Unit = {
    Storage.validatePaths(Seq("hdfs://ns/archive"), "hdfs://ns/out", "hdfs://ns/files")
    assertThrows(classOf[IllegalArgumentException], () =>
      Storage.validatePaths(Seq("file:///source"), "/source/unsafe", "/archives"))
    assertThrows(classOf[IllegalArgumentException], () =>
      Storage.validatePaths(Seq("/checkpoints/sub"), "/results", "/checkpoints"))
  }

  @Test def compareActualWinnersIncludingEmptyMaps(): Unit = {
    val results = new Receipts(2, 2)
    results.accept(1, Receipt(1, 22, Array(Proof(12, 1), Proof())))
    assertThrows(classOf[IllegalArgumentException], () => results.verify(Array(0, 22)))
    results.accept(0, Receipt(0, 8, Array(Proof(), Proof())))
    assertThrows(classOf[IllegalArgumentException], () => results.verify(Array(7, 22)))
    results.verify(Array(8, 22))
    assertEquals(12, results.totals.head.bytes)
    assertThrows(classOf[IllegalArgumentException], () =>
      results.accept(0, Receipt(0, 9, Array(Proof(), Proof()))))
  }
}
