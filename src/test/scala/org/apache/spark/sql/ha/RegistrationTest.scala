package org.apache.spark.sql.ha

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

import org.junit.Assert._
import org.junit.Test

class RegistrationTest {
  @Test def nativeWorkOverlapsSetupAndCannotEscapeItsFailure(): Unit = {
    val begun = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val value = new Object
    val result = RangePipeline.prepare[Object, Object] {
      begun.countDown()
      assertTrue(release.await(10, TimeUnit.SECONDS))
      value
    } { ready =>
      assertTrue(begun.await(10, TimeUnit.SECONDS))
      release.countDown()
      assertSame(value, ready())
      ready()
    }
    assertSame(value, result)
    val denied = new IllegalStateException("denied")
    assertSame(denied, assertThrows(classOf[IllegalStateException], () =>
      RangePipeline.prepare[Int, Unit](throw denied)(ready => { ready(); () })))
    val producer = new IllegalArgumentException("producer")
    assertSame(producer, assertThrows(classOf[IllegalArgumentException], () =>
      RangePipeline.prepare[Int, Unit](throw denied)(_ => throw producer)))
    assertSame(denied, producer.getSuppressed.head)
  }

  @Test def earlyRegistrationIsBoundedAndDrainedEvenWithoutAJob(): Unit = {
    val entered = new CountDownLatch(4)
    val release = new CountDownLatch(1)
    val calls = (1 to 4).map { _ =>
      RangePipeline.prefetch {
        entered.countDown()
        assertTrue(release.await(15, TimeUnit.SECONDS))
      }.get
    }
    try {
      assertTrue(entered.await(10, TimeUnit.SECONDS))
      assertTrue(RangePipeline.prefetch(fail("Saturated prefetch ran")).isEmpty)
      val caller = Thread.currentThread()
      RangePipeline.prepare[Thread, Unit](Thread.currentThread())(ready => assertSame(caller, ready()))
      val ready = new AtomicBoolean()
      RangePipeline.registered(overlap = true)(ready.set(true))(())
      assertTrue(ready.get())
    } finally {
      release.countDown()
      calls.foreach(_.close())
    }
    val failed = new IllegalStateException("early RPC")
    val pending = RangePipeline.prefetch(throw failed).get
    pending.drain()
    assertSame(failed, assertThrows(classOf[IllegalStateException], () => pending.during(())))
    val next = RangePipeline.prefetch(()).get
    assertEquals(42, next.during(42))
  }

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

  @Test def interruptionDrainsRegistrationAndPreservesProducerFailure(): Unit = {
    val completed = new AtomicBoolean()
    val map = new IllegalArgumentException("producer")
    try {
      val failure = assertThrows(classOf[IllegalArgumentException], () =>
        RangePipeline.registered[Unit](overlap = true)(completed.set(true)) {
          Thread.currentThread().interrupt()
          throw map
        })
      assertSame(map, failure)
      assertTrue(completed.get())
      assertTrue(Thread.interrupted())
      completed.set(false)
      assertThrows(classOf[InterruptedException], () =>
        RangePipeline.registered[Unit](overlap = true)(completed.set(true)) {
          Thread.currentThread().interrupt()
        })
      assertTrue(completed.get())
      assertTrue(Thread.interrupted())
    } finally Thread.interrupted()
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
