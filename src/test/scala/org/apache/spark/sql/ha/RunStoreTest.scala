package org.apache.spark.sql.ha

import java.sql.DriverManager
import java.util.UUID
import java.util.concurrent.{Callable, Executors}
import org.junit.Assert._
import org.junit.Test

class RunStoreTest {
  private val url = s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1"
  private val store = new RunStore(url, "run")
  store.init("request")
  private def claim(): Owner = store.claim(10000, 3).get

  @Test def reservationIsFencedAndNeverReusesAnId(): Unit = {
    val owner = claim()
    val key = Digest("native")
    assertEquals(Some(1), store.reserveLayout(owner, key, "layout"))
    assertTrue(store.reserveLayout(owner, key, "different").isEmpty)
    assertEquals(Some("layout"), store.read(s"layout/$key"))
    store.retry(owner)
    val next = claim()
    assertThrows(classOf[Fenced], () => store.reserveLayout(owner, Digest("other"), "layout"))
    assertEquals(2, store.allocate(next))
  }

  @Test def retryIndexChecksLayoutAndScopesSealKeys(): Unit = {
    val owner = claim()
    val exchange = Digest("retained")
    val other = Digest("unrelated")
    val layout = "saved-layout" * 2048
    assertEquals(None -> Set.empty[Int], store.exchangeIndex(exchange))
    store.record(owner, s"layout/$exchange", layout)
    store.seal(owner, s"seal/$other/2", "unrelated", 2, 0L)
    assertEquals(Some(layout) -> Set.empty[Int], store.exchangeIndex(exchange))
    store.seal(owner, s"seal/$exchange/0", "location" * 4096, 2, 0L)
    assertEquals(Some(layout) -> Set(0), store.exchangeIndex(exchange))
    RunStore.use(DriverManager.getConnection(url)) { db =>
      RunStore.use(db.prepareStatement("update ha_artifacts set payload='bad' where item=?")) { sql =>
        sql.setString(1, s"layout/$exchange")
        assertEquals(1, sql.executeUpdate())
      }
    }
    assertThrows(classOf[IllegalArgumentException], () => store.exchangeIndex(exchange))
    assertThrows(classOf[IllegalArgumentException], () => store.exchangeIndex("%"))
  }

  @Test def oneClaimAndFencedPublication(): Unit = {
    val workers = Executors.newFixedThreadPool(6)
    try {
      val attempts = Vector.fill(12)(workers.submit(new Callable[Option[Owner]] {
        def call(): Option[Owner] = store.claim(10000, 3)
      }))
      val winners = attempts.flatMap(_.get())
      assertEquals(1, winners.size)
      val owner = winners.head
      assertEquals(1, store.allocate(owner))
      store.publish(owner, "seed", "path", last = false)
      store.retry(owner)
      val next = claim()
      assertEquals(2, store.allocate(next))
      assertThrows(classOf[Fenced], () => store.publish(owner, "out", "old", last = true))
      assertThrows(classOf[Fenced], () => store.renew(next.copy(token = owner.token), 10000))
      assertThrows(classOf[IllegalArgumentException], () =>
        store.publish(next, "seed", "another-path", last = false))
      store.publish(next, "out", "new", last = true)
      store.init("request")
      store.cancel()
      assertEquals("SUCCEEDED", store.status.state)
      assertEquals(Some("new"), store.read("output/out"))
      assertTrue(store.claim(10000, 3).isEmpty)
      assertThrows(classOf[IllegalArgumentException], () => store.init("other"))
    } finally workers.shutdownNow()
  }

  @Test def compactionKeepsOnlyTheWinningOutputAndTombstone(): Unit = {
    val first = claim()
    val application = store.status.application
    val exchange = Digest("example")
    store.seal(first, s"seal/$exchange/0", "large" * 1000, 2, 32768L)
    store.retry(first)
    assertThrows(classOf[IllegalArgumentException], () => store.compact(0))
    val next = claim()
    store.publish(next, "result", "winner", last = true)
    assertThrows(classOf[IllegalArgumentException], () => store.compact(60000))
    assertEquals(Set(0), store.sealedStarts(exchange))
    store.compact(0)
    store.compact(0)
    assertTrue(store.sealedStarts(exchange).isEmpty)
    assertEquals(Some("winner"), store.read("output/result"))
    assertEquals(Vector(2L), store.history.map(_.term))
    store.init("request")
    assertTrue(store.claim(10000, 3).isEmpty)
    assertEquals(application, store.status.application)
  }

  @Test def resultRemovalPreservesIdempotency(): Unit = {
    val op = new RunStore(s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1", "result")
    val registration = Some("domain" -> "encrypted")
    val owner = op.admission("request", 60000L, 3, registration).get
    op.publishResult(owner, "domain", 2, "packed")
    assertTrue(op.due("domain", 0, 10).contains("result"))
    assertTrue(op.due("other", 0, 10).isEmpty)
    val app = op.retireResult("domain", 0)
    assertThrows(classOf[IllegalArgumentException], () => op.resultLocation("domain", pin = true))
    assertThrows(classOf[IllegalArgumentException], () => op.registered("domain"))
    assertEquals(app, op.retireResult("domain", 0))
    op.compact(0)
    op.forgetResult("domain")
    assertTrue(op.due("domain", 0, 10).isEmpty)
    assertTrue(op.history.isEmpty)
    assertTrue(op.admission("request", 60000L, 3, registration).isEmpty)
    assertThrows(classOf[IllegalArgumentException], () =>
      op.admission("replacement", 60000L, 3, registration))
    op.close()
  }

  @Test def expiredLeasesAndBoundedRetries(): Unit = {
    val old = store.claim(1, 2).get
    Thread.sleep(20)
    assertThrows(classOf[Fenced], () => store.record(old, "seal/k/0", "stale"))
    val next = store.claim(10000, 2).get
    assertEquals(2, next.term)
    assertThrows(classOf[Fenced], () => store.allocate(old))
    store.retry(next)
    assertTrue(store.claim(10000, 2).isEmpty)
    assertEquals("FAILED", store.status.state)
  }

  @Test def strictReplayAndCancellation(): Unit = {
    val first = claim()
    val key = "seal/k/0"
    store.record(first, key, "generation-1")
    store.record(first, "seal/k/2", "sibling")
    assertFalse(store.invalidate(first, key, "wrong", strict = true))
    assertTrue(store.invalidate(first, key, Digest("generation-1"), strict = true))
    assertEquals("REPLAY_BLOCKED", store.status.state)
    assertEquals(None, store.claim(10000, 3))
    assertEquals(Some("generation-1"), store.read(key))
    assertEquals(Some("sibling"), store.read("seal/k/2"))
    store.allowReplay()
    val second = claim()
    store.record(second, key, "generation-2")
    assertThrows(classOf[Fenced], () => store.invalidate(first, key, Digest("generation-2"), true))
    assertFalse(store.invalidate(second, key, Digest("generation-1"), false))
    store.cancel()
    assertThrows(classOf[Fenced], () => store.publish(second, "out", "cancelled", last = true))
    assertThrows(classOf[IllegalArgumentException], () => store.allowReplay())
    assertEquals("CANCELLED", store.status.state)
  }

  @Test def rejectModifiedArtifact(): Unit = {
    store.record(claim(), "seal/k/0", "good")
    val conn = DriverManager.getConnection(url)
    try conn.createStatement().executeUpdate("update ha_artifacts set payload='corrupt'")
    finally conn.close()
    assertThrows(classOf[IllegalArgumentException], () => store.read("seal/k/0"))
  }
}
