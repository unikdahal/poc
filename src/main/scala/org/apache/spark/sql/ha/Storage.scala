package org.apache.spark.sql.ha

import java.io.{EOFException, FileNotFoundException, IOException, InputStream, OutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.{DigestOutputStream, MessageDigest}
import java.util.UUID
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FSDataOutputStream, Path}
import org.apache.spark.deploy.SparkHadoopUtil

case class CheckpointObject(file: String, length: Long, sha256: String)

private[ha] object Storage {
  def validatePaths(inputs: Seq[String], output: String, checkpoints: String): Unit = {
    def normalize(value: String, checkpoint: Boolean = false): String = {
      val uri = new Path(value).toUri.normalize()
      require(uri.getPath.startsWith("/") && !value.split("/").contains("..") && uri.getPath != "/" &&
        uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null)
      val scheme = Option(uri.getScheme).getOrElse("file")
      if (checkpoint && scheme == "s3a") S3.validateRoot(value)
      else require(Set("file", "hdfs")(scheme), "Parquet requires HDFS or POSIX rename semantics")
      s"$scheme://${Option(uri.getAuthority).getOrElse("")}${uri.getPath.stripSuffix("/")}/"
    }
    val destinations = Seq(normalize(output, checkpoint = true), normalize(checkpoints, checkpoint = true))
    require(destinations.distinct.size == 2)
    inputs.map(normalize(_)).foreach { source =>
      require(!destinations.exists(d => source.startsWith(d) || d.startsWith(source)),
        "A snapshot path overlaps a writable run directory")
    }
  }

  // S3A create(overwrite = false) is not an atomic reservation. Never reuse a key,
  // even on Spark task retries, and publish only the winning descriptor in PostgreSQL.
  def uniquePath(directory: Path, suffix: String): Path = {
    require(suffix.matches("[A-Za-z0-9._-]*"))
    new Path(directory, UUID.randomUUID().toString + suffix)
  }

  // An unqualified path must never bypass S3 endpoint and prefix admission via fs.defaultFS.
  def requireFileOrHdfs(conf: Configuration, path: Path): Unit = {
    val scheme = Option(path.toUri.getScheme).getOrElse(FileSystem.getDefaultUri(conf).getScheme)
    require(Set("hdfs", "file")(scheme), "Use HDFS or POSIX, or an explicit s3a:// checkpoint root")
  }

  private def checkpointFs(conf: Configuration, path: Path): FileSystem = {
    if (path.toUri.getScheme != "s3a") requireFileOrHdfs(conf, path)
    path.getFileSystem(conf)
  }

  private def checkLength(fs: FileSystem, path: Path, length: Long): org.apache.hadoop.fs.FileStatus = {
    val status = fs.getFileStatus(path)
    if (!status.isFile || status.getLen != length)
      throw new IOException(s"Checkpoint size mismatch at $path, expected $length bytes")
    status
  }

  def writeFile(conf: Configuration, path: Path)(write: FSDataOutputStream => Unit): Long = {
    val fs = checkpointFs(conf, path)
    val length = LocalCheckpoint.withWriter(fs) { writer =>
      val out = writer.create(path, false)
      RunStore.use(out)(write)
      out.getPos
    }
    checkLength(fs, path, length)
    length
  }

  def writeObject(conf: Configuration, path: Path)(write: OutputStream => Unit): CheckpointObject = {
    val digest = MessageDigest.getInstance("SHA-256")
    val length = writeFile(conf, path)(out => write(new DigestOutputStream(out, digest)))
    CheckpointObject(path.toString, length, java.util.HexFormat.of().formatHex(digest.digest()))
  }

  def openObject(conf: Configuration, obj: CheckpointObject): InputStream = {
    require(obj.sha256.matches("[0-9a-f]{64}"), "Missing checkpoint SHA-256")
    openRange(conf, new Path(obj.file), obj.length, 0, obj.length, obj.sha256)
  }

  def openRange(conf: Configuration, path: Path, length: Long, start: Long, end: Long,
      sha256: String): InputStream = {
    require(0L <= start && start <= end && end <= length, "Invalid checkpoint bounds")
    val input = openChecked(conf, path, length)
    try {
      input.seek(start)
      new Slice(input, end - start, sha256)
    } catch {
      case t: Throwable => input.close(); throw t
    }
  }

  private def openChecked(conf: Configuration, path: Path, length: Long) = {
    val fs = checkpointFs(conf, path)
    val status = checkLength(fs, path, length)
    fs.openFile(path).withFileStatus(status).build().get()
  }

  /** One reader per Flight stream, never shared across identities or retries.
    * Bound retained storage connections to one per active reader. A failed
    * page invalidates the stream and the next RPC opens and checks it afresh.
    */
  final class ResultCursor(conf: Configuration) extends AutoCloseable {
    private var current: CheckpointObject = _
    private var input: org.apache.hadoop.fs.FSDataInputStream = _
    def open(obj: CheckpointObject, start: Long, end: Long, sha256: String): InputStream = {
      require(start >= 0 && start < end && end <= obj.length, "Invalid result bounds")
      if (obj != current) {
        close()
        input = openChecked(conf, new Path(obj.file), obj.length)
        current = obj
      }
      if (input.getPos != start) input.seek(start)
      new Slice(input, end - start, sha256, closeInput = false)
    }
    override def close(): Unit = if (input != null) {
      val stream = input
      current = null
      input = null
      stream.close()
    }
  }

  private case class PackKey(fs: FileSystem, path: Path, length: Long, stage: Int, attempt: Int)
  private val packStatuses = com.google.common.cache.CacheBuilder.newBuilder()
    .maximumSize(4096).expireAfterWrite(60, java.util.concurrent.TimeUnit.SECONDS)
    .build[PackKey, org.apache.hadoop.fs.FileStatus]()

  // An immutable UUID pack can be shared by many reducer tasks. Collapse
  // concurrent HEADs on this executor within one stage attempt. A task retry
  // revalidates against storage. A cached status never replaces a slice digest.
  private[ha] def packStatus(fs: FileSystem, path: Path, length: Long, stage: Int,
      attempt: Int, retry: Boolean): org.apache.hadoop.fs.FileStatus = {
    if (path.toUri.getScheme != "s3a" || retry) return checkLength(fs, path, length)
    val key = PackKey(fs, path, length, stage, attempt)
    try packStatuses.get(key, () => checkLength(fs, path, length))
    catch { case failed: java.util.concurrent.ExecutionException => throw failed.getCause }
  }

  /** A task consumes adjacent slices from the same pack in order. Preserve
    * the open stream across reducer boundaries and verify each digest separately. */
  final class PackCursor(conf: Configuration, ctx: org.apache.spark.TaskContext) {
    private var current: Pack = _
    private var in: org.apache.hadoop.fs.FSDataInputStream = _
    ctx.addTaskCompletionListener[Unit](_ => if (in != null) in.close())
    def open(pack: Pack, i: Int): InputStream = {
      if (current ne pack) {
        if (in != null) in.close()
        val path = new Path(pack.file)
        val fs = checkpointFs(conf, path)
        val status = packStatus(fs, path, pack.offsets.last, ctx.stageId(),
          ctx.stageAttemptNumber(), ctx.attemptNumber() > 0)
        in = fs.openFile(path).withFileStatus(status).build().get()
        current = pack
      }
      val start = pack.offsets(i)
      if (start != in.getPos) in.seek(start)
      new Slice(in, pack.offsets(i + 1) - start, pack.digest(i), closeInput = false)
    }
  }

  /** Hash the exact range, including skipped bytes. Successful readers must drain it.
    * Cancellation may close early without fetching the rest of a large object.
    */
  final class Slice(input: InputStream, private var left: Long, sha256: String, closeInput: Boolean = true) extends InputStream {
    require(left >= 0 && sha256.matches("[0-9a-f]{64}"))
    private val digest = MessageDigest.getInstance("SHA-256")
    private def verify(): Unit = {
      if (left == 0 && java.util.HexFormat.of().formatHex(digest.digest()) != sha256)
        throw new IOException("Checkpoint SHA-256 mismatch")
    }
    verify()
    override def read(): Int = {
      if (left == 0) return -1
      val b = input.read()
      if (b == -1) throw new EOFException("Truncated checkpoint")
      digest.update(b.toByte)
      left -= 1
      verify()
      b
    }
    override def read(bytes: Array[Byte], offset: Int, size: Int): Int = {
      java.util.Objects.checkFromIndexSize(offset, size, bytes.length)
      if (size == 0) return 0
      if (left == 0) return -1
      val n = input.read(bytes, offset, math.min(left, size.toLong).toInt)
      if (n == -1) throw new EOFException("Truncated checkpoint")
      digest.update(bytes, offset, n)
      left -= n
      verify()
      n
    }
    override def close(): Unit = if (closeInput) input.close()
  }

  /** Hash a sorted set of fixed-size entry digests. No data pages are read on restart.
    * The storage system must enforce immutability for the supplied snapshot paths.
    */
  def manifest(path: String, conf: Configuration): String = RecoveryMetrics.timed("manifest") {
    val root = new Path(path)
    if (root.toUri.getScheme != "s3a") requireFileOrHdfs(conf, root)
    val fs = root.getFileSystem(conf)
    val entries = new java.util.ArrayList[Array[Byte]]()
    val hash = MessageDigest.getInstance("SHA-256")
    def add(f: org.apache.hadoop.fs.FileStatus): Unit = {
      require(!f.isSymlink, "Symlinks cannot be pinned")
      val identity = Codec.encode((f.getPath.toString, f.getLen, f.getModificationTime))
      entries.add(hash.digest(identity.getBytes(UTF_8)))
    }
    if (LocalCheckpoint.standard(fs)) {
      // listFiles builds LocatedFileStatus, which resolves owner, group and
      // permissions (a shell invocation per file without libhadoop). We need
      // only the path, length and mtime. Keep Hadoop's checksum filter.
      val local = fs.asInstanceOf[org.apache.hadoop.fs.LocalFileSystem]
      def rejectLink(p: Path): Unit = require(!java.nio.file.Files.isSymbolicLink(
        local.pathToFile(p).toPath), "Symlinks cannot be pinned")
      rejectLink(root)
      val pending = new java.util.ArrayDeque[Path]()
      pending.push(root)
      while (!pending.isEmpty) {
        val children = local.listStatusIterator(pending.pop())
        while (children.hasNext) {
          val f = children.next()
          rejectLink(f.getPath)
          if (f.isDirectory) pending.push(f.getPath) else add(f)
        }
      }
    } else {
      // Preserve the connector's own recursive, paged listing (one prefix
      // traversal on S3A) and custom filesystem policies.
      val files = fs.listFiles(root, true)
      while (files.hasNext) add(files.next())
    }
    entries.sort((a, b) => java.util.Arrays.compareUnsigned(a, b))
    entries.forEach(b => hash.update(b))
    java.util.HexFormat.of().formatHex(hash.digest())
  }

  def clean(batch: Batch, dryRun: Boolean = false): Unit = {
    val run = batch.db.retired(batch.retention)
    val storage = new org.apache.spark.SparkConf(false)
      .setAll(batch.options.filter(_._1.startsWith("spark.hadoop.")))
    val conf = SparkHadoopUtil.get.newConfiguration(storage)
    if (batch.icebergOutput.isEmpty) cleanOutputs(batch.db, batch.root, batch.steps,
      batch.retention, conf, dryRun)
    if (!dryRun) {
      cleanRun(conf, batch.checkpoints, run)
      batch.db.compact(batch.retention)
      println(s"HA CLEANED run=$run")
    } else println(s"HA GC_PREVIEW run=$run checkpoints=true")
  }

  private[ha] def cleanOutputs(db: RunStore, root: String, steps: Seq[String], retention: Long,
      conf: Configuration, dryRun: Boolean): Unit = {
    val run = db.retired(retention)
    require(run.matches("ha[0-9a-f]{32}"))
    val status = db.status
    def check(step: String, term: Long): String = {
      require(step.matches("[a-z][a-z0-9_]{0,63}") && steps.contains(step) &&
        term >= 1 && term <= status.term)
      s"$root/$run/$step/$term"
    }
    // Validate all winners before considering any deletion. In particular an
    // adopted write from a previous term is never an orphan.
    val winners = steps.flatMap { step =>
      val value = db.read(s"output/$step")
      require(value.isDefined || status.state != "SUCCEEDED", "Missing output pointer")
      value.map { item =>
        val out = Codec.decode(item, classOf[Output])
        require(out.path == check(step, out.term))
        out.path
      }
    }.toSet
    val candidates = db.writerKeys.map { key =>
      val parts = key.split("/", -1)
      require(parts.length == 3 && parts.head == "write" && parts.last.matches("[1-9][0-9]*"))
      val term = parts.last.toLong
      val expected = check(parts(1), term)
      db.read(key).foreach { data =>
        val out = Codec.decode(data, classOf[Output])
        require(out.path == expected && out.term == term)
      }
      (new Path(expected), parts(1), term)
    }
    candidates.foreach { case (path, step, term) =>
      if (!winners(check(step, term))) {
        val fs = checkpointFs(conf, path)
        if (fs.exists(path)) {
          Seq(path.getParent.getParent, path.getParent, path).foreach { p =>
            val status = fs.getFileLinkStatus(p)
            require(status.isDirectory && !status.isSymlink, "Unsafe output directory")
          }
          println(s"HA GC_WRITER run=$run step=$step term=$term dryRun=$dryRun")
          if (!dryRun) require(fs.delete(path, true) || !fs.exists(path), "Failed to remove abandoned output")
        }
      }
    }
  }

  def cleanRun(conf: Configuration, root: String, run: String): Unit = {
    require(run.matches("ha[0-9a-f]{32}"))
    if (new Path(root).toUri.getScheme == "s3a") S3.validateRoot(root)
    val directory = new Path(root, run)
    val fs = checkpointFs(conf, directory)
    try {
      val status = fs.getFileLinkStatus(directory)
      require(status.isDirectory && !status.isSymlink, "Unsafe checkpoint directory")
      fs.delete(directory, true)
    } catch {
      case _: FileNotFoundException => // Already collected or no checkpoint was ever written.
    }
    require(!fs.exists(directory), "Failed to remove checkpoint directory")
  }
}

/** _SUCCESS is written last by the pinned Hadoop committer. A previous term's immutable
  * write can be adopted even when its driver died before publishing the SQL pointer.
  */
private[ha] final class OutputJournal(store: RunStore, owner: Owner, step: String, base: String,
    conf: Configuration, last: Boolean) {
  private val s3 = new Path(base).toUri.getScheme == "s3a"
  if (!s3) Storage.requireFileOrHdfs(conf, new Path(base))
  private def key(term: Long) = s"write/$step/$term"
  private def path(term: Long) = s"$base/$step/$term"

  def intent(schema: String): Output = {
    val output = Output(path(owner.term), schema, owner.term)
    store.record(owner, key(owner.term), Codec.encode(output))
    output
  }

  private def committed(output: Output): Boolean = {
    val success = new Path(output.path, "_SUCCESS")
    val fs = success.getFileSystem(conf)
    if (!fs.exists(success) || !fs.getFileStatus(success).isFile) false
    else if (!s3) true
    else {
      val marker = org.apache.hadoop.fs.s3a.commit.files.SuccessData.load(fs, success)
      marker.validate()
      require(marker.getCommitter.toLowerCase(java.util.Locale.ROOT).contains("magic"),
        "Expected an S3A magic commit marker")
      true
    }
  }

  def adopt(): Option[Output] =
    (1L until owner.term).reverseIterator.flatMap { prior =>
      store.read(key(prior)).map { data =>
        val output = Codec.decode(data, classOf[Output])
        require(output.term == prior && output.path == path(prior))
        output
      }
    }.find(committed).map { output =>
      println(s"HA ADOPT step=$step writer=${output.term} term=${owner.term}")
      complete(output)
    }

  def complete(output: Output): Output = {
    require(output.path == path(output.term) && output.term <= owner.term && committed(output),
      "Parquet write is missing its commit marker")
    val result = output.copy(manifest = Storage.manifest(output.path, conf))
    store.publish(owner, step, Codec.encode(result), last)
    println(s"HA COMMIT step=$step term=${owner.term} writer=${output.term}")
    result
  }
}
