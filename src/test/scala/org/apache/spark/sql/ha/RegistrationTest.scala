package org.apache.spark.sql.ha

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import org.junit.Assert._
import org.junit.Test

class RegistrationTest {
  @Test def producersCanStartButCannotCommitBeforeRegistration(): Unit = {
    val started = new CountDownLatch(1)
    val produced = new CountDownLatch(1)
    val registered = new AtomicBoolean()
    val result = RangePipeline.registered(overlap = true) {
      started.countDown()
      assertTrue(produced.await(10, TimeUnit.SECONDS))
      registered.set(true)
    } {
      assertTrue(started.await(10, TimeUnit.SECONDS))
      assertFalse(registered.get())
      produced.countDown()
      42
    }
    assertTrue(registered.get())
    assertEquals(42, result)
    registered.set(false)
    RangePipeline.registered(overlap = false)(registered.set(true))(assertTrue(registered.get()))
  }

  @Test def registrationCannotBeLostOrMaskTheJobFailure(): Unit = {
    val rpc = new IllegalStateException("rpc")
    val map = new IllegalArgumentException("producer")
    assertSame(rpc, assertThrows(classOf[IllegalStateException], () =>
      RangePipeline.registered(overlap = true)(throw rpc)(())))
    val failure = assertThrows(classOf[IllegalArgumentException], () =>
      RangePipeline.registered[Unit](overlap = true)(throw rpc)(throw map))
    assertSame(map, failure)
    assertEquals(1, failure.getSuppressed.length)
    assertSame(rpc, failure.getSuppressed.head)
  }
}
