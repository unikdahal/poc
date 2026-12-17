package org.apache.spark.sql.ha

import java.nio.file.{Files, Paths}
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.JavaConverters._

import io.fabric8.kubernetes.api.model.{OwnerReferenceBuilder, Pod, PodBuilder}
import io.fabric8.kubernetes.client.utils.Serialization
import org.apache.spark.SparkConf
import org.apache.spark.deploy.k8s.{KubernetesConf, KubernetesUtils}
import org.apache.spark.deploy.k8s.features.BasicExecutorFeatureStep
import org.apache.spark.resource.ResourceProfile
import org.junit.Assert._
import org.junit.Test

class KubernetesDriverTest {
  private val db = new RunStore(s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1", "pod-test")
  db.init("request")
  private val limits = Deadlines(60000, 60000, 60000, 60000)
  private val unexpectedHalt: Int => Unit = code => fail(s"Unexpected halt $code")
  private def pod(start: Owner => Unit): Int =
    KubernetesDriver.run(db, 5000, 2, limits, () => (), unexpectedHalt)(start)

  @Test def onlyOneAttemptPerPodAndDurableSuccess(): Unit = {
    assertEquals(1, pod(_ => ()))
    assertEquals("READY", db.status.state)
    assertEquals(1L, db.status.term)
    assertEquals(0, pod(owner => db.publish(owner, "result", "path", last = true)))
    assertEquals(0, pod(_ => fail("Published run launched Spark")))
    assertEquals(2L, db.status.term)
    assertEquals(Some("path"), db.read("output/result"))
  }

  @Test def admissionChecksRequestBeforeLaunching(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () =>
      KubernetesDriver.run(db, 5000, 2, limits, () => (), unexpectedHalt, Some("changed"))(
        _ => fail("Changed request launched Spark")))
    assertEquals(0L, db.status.term)
    assertEquals(0, KubernetesDriver.run(db, 5000, 2, limits, () => (), unexpectedHalt,
      Some("request"))(owner => db.publish(owner, "result", "winner", last = true)))
  }

  @Test def aStalledClaimMustNotStartAnExpiredOwner(): Unit = {
    val halted = new AtomicInteger(-1)
    val starts = new AtomicInteger
    val result = KubernetesDriver.run(db, 100, 2, limits, () => Thread.sleep(150),
      halted.set)(_ => starts.incrementAndGet())
    assertEquals(1, result)
    assertEquals(1, halted.get())
    assertEquals(0, starts.get())
    assertEquals(0, pod(owner => db.publish(owner, "result", "winner", last = true)))
    assertEquals("lease_expired", db.history.head.reason)
  }

  @Test def replacementWaitsForOwnerWithoutSpendingAnotherAttempt(): Unit = {
    val old = db.claim(30000, 2).get
    val waits = new AtomicInteger
    val result = KubernetesDriver.run(db, 2000, 2, limits, () => {
      if (waits.incrementAndGet() == 1) db.retry(old)
    }, unexpectedHalt) { next =>
      assertEquals(2L, next.term)
      assertThrows(classOf[Fenced], () => db.publish(old, "result", "stale", last = true))
      db.publish(next, "result", "winner", last = true)
    }
    assertEquals(0, result)
    assertTrue(waits.get() >= 2)
    assertEquals(Some("winner"), db.read("output/result"))
  }

  @Test def timeoutFencesBeforeHaltingAHungDriver(): Unit = {
    val resume = new CountDownLatch(1)
    val exited = new CountDownLatch(1)
    val halted = new AtomicInteger(-1)
    try {
      val result = KubernetesDriver.run(db, 1000, 2, limits.copy(launch = 0), () => (), code => {
        assertEquals("READY", db.status.state)
        halted.set(code)
      }) { _ =>
        try resume.await() finally exited.countDown()
      }
      assertEquals(1, result)
      assertEquals(1, halted.get())
      assertEquals("launch_timeout", db.history.head.reason)
    } finally resume.countDown()
    assertTrue(exited.await(5, TimeUnit.SECONDS))
    assertEquals(0, pod(owner => db.publish(owner, "result", "new", last = true)))
  }

  @Test def durableFailureExitsWithJobFailurePolicyCode(): Unit = {
    assertEquals(1, pod(_ => ()))
    assertEquals(1, pod(_ => ()))
    assertEquals(20, pod(_ => fail("Exceeded attempt budget")))
    assertEquals("FAILED", db.status.state)
  }

  @Test def activeCancellationStopsTheSchedulerAndFailsTheJob(): Unit = {
    val resume = new CountDownLatch(1)
    val halted = new AtomicInteger(-1)
    val pulses = new AtomicInteger
    try {
      val result = KubernetesDriver.run(db, 2000, 2, limits, () => {
        if (pulses.incrementAndGet() == 2) db.cancel()
      }, halted.set) { _ => resume.await() }
      assertEquals(20, halted.get())
      assertEquals(20, result)
      assertEquals("CANCELLED", db.status.state)
      assertEquals("cancelled", db.history.head.reason)
    } finally resume.countDown()
  }

  @Test def cancellationAndQuarantineDoNotRetry(): Unit = {
    assertEquals(20, pod { owner =>
      db.record(owner, "seal/k/0", "value")
      db.invalidate(owner, "seal/k/0", Digest("value"), strict = true)
    })
    assertEquals("REPLAY_BLOCKED", db.status.state)
    assertEquals(20, pod(_ => fail("Quarantine bypassed")))
    db.allowReplay(restore = true)
    assertEquals(20, pod(_ => db.cancel()))
    assertEquals("CANCELLED", db.status.state)
  }

  @Test def configurePodIdentityAndFileAuthentication(): Unit = {
    val env = Map("POD_NAME" -> "rollup-001-xyz", "POD_NAMESPACE" -> "batch-ha",
      "POD_IP" -> "10.0.0.4", "POD_UID" -> "pod-uid",
      "HA_EXECUTOR_IMAGE" -> "registry.example.com/batch-ha:v1",
      "HA_SPARK_SECRET_FILE" -> "/run/batch-ha/keys/spark")
    val conf = new SparkConf(false).setMaster("k8s://https://kubernetes.default.svc:443")
      .set("spark.driver.host", "old").set("spark.kubernetes.driver.pod.name", "old")
    KubernetesDriver.configure(conf, env)
    assertEquals("client", conf.get("spark.submit.deployMode"))
    assertEquals("10.0.0.4", conf.get("spark.driver.host"))
    assertEquals("10.0.0.4", conf.get("spark.driver.bindAddress"))
    assertEquals("batch-ha", conf.get("spark.kubernetes.namespace"))
    assertEquals(env("POD_NAME"), conf.get("spark.kubernetes.driver.pod.name"))
    assertEquals("ha-pod-uid", conf.get("spark.kubernetes.executor.podNamePrefix"))
    assertEquals(env("HA_EXECUTOR_IMAGE"), conf.get("spark.kubernetes.executor.container.image"))
    assertEquals("batch-ha-executor", conf.get("spark.kubernetes.authenticate.executor.serviceAccountName"))
    assertEquals(env("HA_SPARK_SECRET_FILE"), conf.get("spark.authenticate.secret.file"))
    assertFalse(conf.contains("spark.authenticate.secret"))
    assertThrows(classOf[IllegalArgumentException], () =>
      KubernetesDriver.configure(conf, env - "POD_IP"))
    assertThrows(classOf[IllegalArgumentException], () =>
      KubernetesDriver.configure(conf, env - "POD_UID"))
    Seq("spark.executorEnv._SPARK_AUTH_SECRET", "spark.kubernetes.authenticate.oauthToken",
      "spark.kubernetes.authenticate.driver.oauthToken").foreach { key =>
      assertThrows(classOf[IllegalArgumentException], () =>
        KubernetesDriver.configure(conf.clone().set(key, "unsafe"), env))
    }
    assertThrows(classOf[IllegalArgumentException], () =>
      KubernetesDriver.configure(conf.set("spark.authenticate.secret", "unsafe"), env))
  }

  @Test def sparkBuildsAnOwnedExecutorWithNoInlineCredentials(): Unit = {
    val file = Files.createTempFile("spark-auth", ".key")
    try {
      Files.write(file, UUID.randomUUID().toString.getBytes("UTF-8"))
      val conf = new SparkConf(false).setMaster("k8s://https://kubernetes.default.svc:443")
        .setAppName("rollup").set("spark.authenticate", "true").set("spark.driver.port", "7078")
      KubernetesDriver.configure(conf, Map("POD_NAME" -> "driver-123", "POD_IP" -> "10.0.0.4",
        "POD_NAMESPACE" -> "batch-ha", "POD_UID" -> "pod-uid", "HA_EXECUTOR_IMAGE" -> "example.com/ha:v1",
        "HA_SPARK_SECRET_FILE" -> file.toString))
      val manager = new org.apache.spark.SecurityManager(conf)
      manager.initializeAuth()
      val driver = new PodBuilder().withNewMetadata().withName("driver-123")
        .withUid("pod-uid").endMetadata().build()
      val template = Serialization.unmarshal(
        Files.readString(Paths.get("deploy/kubernetes/executor.yaml")), classOf[Pod])
      val executor = new BasicExecutorFeatureStep(
        KubernetesConf.createExecutorConf(conf, "1", "app-1", Some(driver)), manager,
        ResourceProfile.getOrCreateDefaultProfile(conf))
        .configurePod(KubernetesUtils.selectSparkContainer(template, None))
      val variables = executor.container.getEnv.asScala.map(v => v.getName -> v.getValue).toMap
      assertEquals("pod-uid", executor.pod.getMetadata.getOwnerReferences.get(0).getUid)
      assertEquals("pod-uid", executor.pod.getMetadata.getLabels.get(ExecutorReaper.DriverUid))
      assertEquals("example.com/ha:v1", executor.container.getImage)
      assertEquals("executor", executor.container.getArgs.get(0))
      assertTrue(variables("SPARK_DRIVER_URL").contains("@10.0.0.4:7078"))
      assertFalse(variables.contains("_SPARK_AUTH_SECRET"))
      assertFalse(variables.values.exists(v => v != null && v.contains(manager.getSecretKey())))
      assertEquals(java.lang.Boolean.FALSE, executor.pod.getSpec.getAutomountServiceAccountToken)
      assertEquals("batch-ha-executor", executor.pod.getSpec.getServiceAccountName)
      assertEquals(Seq("batch-ha-keys-v1"), executor.pod.getSpec.getVolumes.asScala
        .flatMap(v => Option(v.getSecret).map(_.getSecretName)).toSeq)
    } finally Files.deleteIfExists(file)
  }

  @Test def reapOnlyAnUnambiguousTerminalControllerInTheSameNamespace(): Unit = {
    def podWithRole(name: String, role: String): Pod = new PodBuilder().withNewMetadata()
      .withNamespace("batch-ha").withName(name).withUid(s"$name-uid")
      .addToLabels("app.kubernetes.io/name", "batch-ha")
      .addToLabels("app.kubernetes.io/component", role).endMetadata().build()
    val driver = new PodBuilder(podWithRole("driver", "driver")).withNewStatus()
      .withPhase("Failed").endStatus().build()
    val ref = new OwnerReferenceBuilder().withApiVersion("v1").withKind("Pod")
      .withController(true).withName("driver").withUid("driver-uid").build()
    val executor = new PodBuilder(podWithRole("executor", "executor")).editMetadata()
      .addToLabels(ExecutorReaper.DriverUid, "driver-uid").addToOwnerReferences(ref)
      .endMetadata().build()
    def orphan: Boolean = ExecutorReaper.orphan(executor, driver)
    assertTrue(orphan)
    Seq("Pending", "Running", "Unknown").foreach { phase =>
      driver.getStatus.setPhase(phase)
      assertFalse(orphan)
    }
    driver.getStatus.setPhase("Succeeded")
    assertTrue(orphan)
    driver.getMetadata.setUid("replacement")
    assertFalse(orphan)
    driver.getMetadata.setUid("driver-uid")
    driver.getMetadata.setNamespace("other")
    assertFalse(orphan)
    driver.getMetadata.setNamespace("batch-ha")
    val refs = executor.getMetadata.getOwnerReferences
    refs.get(0).setController(null)
    assertFalse(orphan)
    refs.get(0).setController(true)
    refs.add(ref)
    assertFalse(orphan)
    refs.remove(1)
    executor.getMetadata.getLabels.remove(ExecutorReaper.DriverUid)
    assertFalse(orphan)
  }
}
