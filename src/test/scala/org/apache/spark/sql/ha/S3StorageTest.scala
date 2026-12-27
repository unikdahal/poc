package org.apache.spark.sql.ha

import java.io.{IOException, InputStream}
import java.nio.file.Files
import java.security.MessageDigest

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.SparkConf
import org.apache.spark.deploy.SparkHadoopUtil
import org.junit.Assert._
import org.junit.{Assume, Test}

class S3StorageTest {
  private val root = "s3a://ha-test/checkpoints"
  private val prefix = "spark.hadoop.fs.s3a."
  private val options = Map(
    prefix + "endpoint" -> "https://storage.example.org:9000",
    prefix + "endpoint.region" -> "us-east-1",
    prefix + "path.style.access" -> "true",
    prefix + "aws.credentials.provider" -> "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")

  @Test def explicitDestinationsUseS3(): Unit = {
    Storage.validatePaths(Seq("/snapshot"), "hdfs://ns/results", root)
    Storage.validatePaths(Seq("/snapshot"), "/results", root)
    Storage.validatePaths(Nil, root, "/local")
    assertThrows(classOf[IllegalArgumentException], () =>
      Storage.validatePaths(Seq(root), "/local", "/archives"))
    val conf = new Configuration(false)
    conf.set("fs.defaultFS", "s3a://ha-test")
    assertThrows(classOf[IllegalArgumentException], () =>
      new OutputJournal(null, null, "step", "/results", conf, last = true))
    assertThrows(classOf[IllegalArgumentException], () =>
      Storage.cleanRun(conf, "/unsafe", "ha" + "a" * 32))
    for (invalid <- Seq("s3://ha-test/checkpoints", "s3a://ha-test/", "s3a:///checkpoints",
      "s3a://user:password@ha-test/cp", "s3a://ha-test:80/cp", "s3a://127.0.0.1/cp",
      root + "/../elsewhere", root + "?token", root + "#tag", root + "/*",
      root + "/%2e%2e", root + "//other")) {
      assertThrows(classOf[IllegalArgumentException], () =>
        Storage.validatePaths(Nil, "/local", invalid))
    }
  }

  @Test def verifyS3AConfigurationWithoutSecretsOrNetwork(): Unit = {
    S3.validate(root, options, production = true)
    S3.validate(root, Map.empty, production = true)
    S3.validate("/checkpoints", Map.empty, production = true)
    for ((setting, value) <- Seq("endpoint" -> "http://insecure", "endpoint" -> "https://host/path",
      "endpoint" -> "https://user:pass@host", "endpoint" -> "host:99999",
      "endpoint" -> "https://host?q", "endpoint.region" -> "bad region",
      "path.style.access" -> "tru", "connection.ssl.enabled" -> "false",
      "bucket.ha-test.connection.ssl.enabled" -> "false", "bucket.ha-test.endpoint" -> "ftp://host",
      "multipart.purge" -> "true", "access.key" -> "fake", "bucket.ha-test.secret.key" -> "fake",
      "aws.credentials.provider" -> "", "aws.credentials.provider" -> "java.lang.String",
      "aws.credentials.provider" -> "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
      "aws.credentials.provider" -> "missing.Provider")) {
      assertThrows(setting, classOf[IllegalArgumentException], () =>
        S3.validate(root, options.updated(prefix + setting, value), production = true))
    }
  }

  private def hash(bytes: Array[Byte]): String =
    java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

  private def read(input: InputStream): Array[Byte] = try input.readAllBytes() finally input.close()

  @Test def localRoundTrip(): Unit = {
    val base = new Path(Files.createTempDirectory("ha-checkpoints-").toUri)
    val conf = new Configuration()
    try exercise(conf, base.toString, 321)
    finally base.getFileSystem(conf).delete(base, true)
  }

  @Test def missingDigestFailsOnEveryBackend(): Unit = {
    val legacy = Codec.decode("""{"first":0,"file":"hdfs://ns/old.pack","offsets":[0,9]}""",
      classOf[Pack])
    assertThrows(classOf[IllegalArgumentException], () => legacy.digest(0))
    assertThrows(classOf[IllegalArgumentException], () => legacy.copy(file = root + "/data").digest(0))
  }

  /** bin/test-s3 creates the bucket on an isolated, ephemeral loopback server. */
  @Test def s3aRoundTrip(): Unit = {
    val port = sys.env.get("HA_S3_TEST_PORT")
    Assume.assumeTrue("Use bin/test-s3 to run the S3A integration test", port.isDefined)
    require(sys.env.get("AWS_ACCESS_KEY_ID").contains("ha-test-access") &&
      sys.env.get("AWS_SECRET_ACCESS_KEY").contains("ha-test-secret"))
    val config = options ++ Map(
      prefix + "endpoint" -> s"http://127.0.0.1:${port.get.toInt}",
      prefix + "connection.ssl.enabled" -> "false",
      prefix + "multipart.size" -> "5M",
      prefix + "multipart.threshold" -> "5M",
      prefix + "fast.upload.buffer" -> "array")
    S3.validate(root, config, production = false)
    val settings = new SparkConf(false).setAll(config).setMaster("local[2]")
      .setAppName("s3-output").set("spark.ui.enabled", "false")
    S3.output(settings, root)
    val spark = org.apache.spark.sql.SparkSession.builder().config(settings).getOrCreate()
    val db = new RunStore("jdbc:h2:mem:s3output;DB_CLOSE_DELAY=-1", "object-writer")
    try {
      db.init("request")
      val owner = db.claim(120000, 2).get
      def journal(who: Owner) = new OutputJournal(db, who, "result",
        "s3a://ha-test/results/" + db.status.application, spark.sparkContext.hadoopConfiguration, true)
      val data = spark.range(0, 1000, 1, 2)
      val out = journal(owner).intent(data.schema.json)
      data.write.parquet(out.path)
      db.retry(owner)
      val next = db.claim(120000, 2).get
      val adopted = journal(next).adopt().get
      assertEquals(out.path, adopted.path)
      assertEquals(1000L, spark.read.parquet(adopted.path).count())
      assertEquals("SUCCEEDED", db.status.state)

      // Compare identical bytes and physical S3A metadata and stream opens.
      // VM-local counters are sampled only after all Spark writes have finished.
      import org.apache.hadoop.fs.s3a.{S3AFileSystem, Statistic}
      val keyPath = Files.createTempFile("ha-arrow", ".key")
      try {
        val key = KeyRef.admit(Files.write(keyPath, new Array[Byte](32)).toString)
        val service = new SqlOperations(spark, name => new RunStore(
          "jdbc:h2:mem:s3output;DB_CLOSE_DELAY=-1", name), key, root, "s3-read",
          config.updated("mode", "local"))
        val id = OperationId("test", "reader", java.util.UUID.randomUUID())
        val result = service.execute(id, "SELECT id FROM range(0,10000,1,1)")
        assertEquals(3, result.pages.size)
        assertEquals(1, result.pages.map(_.obj.file).distinct.size)
        val stats = new Path(root).getFileSystem(spark.sparkContext.hadoopConfiguration)
          .asInstanceOf[S3AFileSystem].getInstrumentation
        def heads = stats.getCounterValue(Statistic.OBJECT_METADATA_REQUESTS)
        def opens = stats.getCounterValue(Statistic.STREAM_READ_OPENED)
        val h0 = heads
        val o0 = opens
        val reference = result.pages.indices.map(i => service.fetch(id, i)).toVector
        val h1 = heads
        val o1 = opens
        var delivered = 0
        service.streamPages(id, 0, 3, () => true) { (page, bytes) =>
          assertEquals(delivered, page)
          assertArrayEquals(reference(page), bytes)
          delivered += 1
        }
        assertEquals(3, delivered)
        val h2 = heads
        val o2 = opens
        println(s"S3A RESULT pages=3 independent_heads=${h1-h0} independent_opens=${o1-o0} " +
          s"stream_heads=${h2-h1} stream_opens=${o2-o1}")
        assertEquals(3L, h1 - h0)
        assertEquals(3L, o1 - o0)
        assertEquals(1L, h2 - h1)
        assertEquals(1L, o2 - o1)
        assertEquals(1, service.acknowledge(id, 0))
        assertThrows(classOf[IllegalArgumentException], () =>
          service.streamPages(id, 0, 3, () => true)((_, _) => fail("stale read")))
        var requests = 0
        service.streamPages(id, 1, 3, () => requests < 1) { (page, bytes) =>
          assertEquals(1, page)
          assertArrayEquals(reference(page), bytes)
          requests += 1
        }
        assertEquals(1, requests)
      } finally Files.deleteIfExists(keyPath)
    } finally {
      db.close()
      spark.stop()
    }
    val conf = SparkHadoopUtil.get.newConfiguration(new SparkConf(false).setAll(config))
    val fs = new Path(root).getFileSystem(conf)
    try {
      assertEquals("org.apache.hadoop.fs.s3a.S3AFileSystem", fs.getClass.getName)
      val pack = Storage.uniquePath(new Path(root), ".pack")
      val size = Storage.writeFile(conf, pack)(_.write(Array[Byte](1, 2, 3)))
      val status = Storage.packStatus(fs, pack, size, 9, 0, retry = false)
      assertSame(status, Storage.packStatus(fs, pack, size, 9, 0, retry = false))
      assertNotSame(status, Storage.packStatus(fs, pack, size, 9, 1, retry = false))
      assertNotSame(status, Storage.packStatus(fs, pack, size, 9, 0, retry = true))
      assertTrue(fs.delete(pack, false))
      exercise(conf, root, 6 * 1024 * 1024 + 1)
    } finally fs.close()
  }

  private def exercise(conf: Configuration, base: String, size: Int): Unit = {
    val run = "ha" + "a" * 32
    val directory = new Path(base, run + "/1")
    val fs = directory.getFileSystem(conf)
    val path = Storage.uniquePath(directory, ".pack")
    assertNotEquals(path, Storage.uniquePath(directory, ".pack"))
    val data = Array.tabulate[Byte](size)(_.toByte)
    val obj = Storage.writeObject(conf, path) { output =>
      output.write(data.head.toInt)
      output.write(data, 1, data.length - 1)
    }
    assertEquals(hash(data), obj.sha256)
    assertEquals(size.toLong, obj.length)
    assertThrows(classOf[IOException], () => Storage.writeObject(conf, path)(_.write(1)))
    assertArrayEquals(data, read(Storage.openObject(conf, Codec.decode(Codec.encode(obj),
      classOf[CheckpointObject]))))
    val broken = obj.copy(sha256 = "0" * 64)
    assertThrows(classOf[IOException], () => read(Storage.openObject(conf, broken)))
    assertThrows(classOf[IOException], () => Storage.openObject(conf, obj.copy(length = size + 1)))
    assertThrows(classOf[IllegalArgumentException], () =>
      Storage.openRange(conf, path, size, 10, size + 1, obj.sha256))

    val pack = Pack(0, obj.file, Array(0L, 19L, 19L, size.toLong),
      Array(hash(data.take(19)), hash(Array.emptyByteArray), hash(data.drop(19))))
    val archive = Codec.decode(Codec.encode(Archive("app", Array(pack))), classOf[Archive])
    archive.validate(Array(Proof(19, 1), Proof(), Proof(size - 19, 1)))
    assertArrayEquals(data.take(19), read(archive.open(conf, 0)))
    assertEquals(0, read(archive.open(conf, 1)).length)
    val tail = archive.open(conf, 2)
    try {
      assertEquals(19, tail.read())
      assertEquals(10, tail.skip(10))
      assertArrayEquals(data.drop(30), tail.readAllBytes())
    } finally tail.close()

    // Simulate external corruption under the same key even when HEAD reports the right size.
    data(4) = (data(4) ^ 1).toByte
    val changed = fs.create(path, true)
    try changed.write(data) finally changed.close()
    assertThrows(classOf[IOException], () => read(archive.open(conf, 0)))
    assertThrows(classOf[IOException], () => read(Storage.openObject(conf, obj)))
    assertArrayEquals(data.drop(19), read(archive.open(conf, 2)))
    fs.create(path, true).close()
    assertThrows(classOf[IOException], () => archive.open(conf, 0))

    val orphan = Storage.uniquePath(directory, ".bin")
    assertThrows(classOf[IOException], () => Storage.writeObject(conf, orphan) { output =>
      output.write(1)
      throw new IOException("lost task")
    })
    val sibling = Storage.uniquePath(new Path(base, run + "-backup"), ".bin")
    val empty = Storage.writeObject(conf, sibling)(_ => ())
    assertEquals(0, read(Storage.openObject(conf, empty)).length)
    assertThrows(classOf[IllegalArgumentException], () => Storage.cleanRun(conf, base, "../" + run))
    Storage.cleanRun(conf, base, run)
    Storage.cleanRun(conf, base, run)
    assertFalse(fs.exists(path))
    assertFalse(fs.exists(orphan))
    assertTrue(fs.exists(sibling))
  }
}
