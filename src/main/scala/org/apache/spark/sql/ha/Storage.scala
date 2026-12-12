package org.apache.spark.sql.ha

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.deploy.SparkHadoopUtil

private[ha] object Storage {
  def validatePaths(inputs: Seq[String], output: String, checkpoints: String): Unit = {
    def normalize(value: String): String = {
      val uri = new Path(value).toUri.normalize()
      require(!uri.getPath.split("/").contains("..") && uri.getPath != "/" &&
        uri.getUserInfo == null && uri.getQuery == null && uri.getFragment == null)
      val scheme = Option(uri.getScheme).getOrElse("file")
      require(Set("file", "hdfs")(scheme), "Storage requires HDFS or POSIX rename semantics")
      s"$scheme://${Option(uri.getAuthority).getOrElse("")}${uri.getPath.stripSuffix("/")}/"
    }
    val destinations = Seq(output, checkpoints).map(normalize)
    require(destinations.distinct.size == 2)
    inputs.map(normalize).foreach { source =>
      require(!destinations.exists(d => source.startsWith(d) || d.startsWith(source)),
        "A snapshot path overlaps a writable run directory")
    }
  }

  /** Hash a sorted set of fixed-size entry digests. No data pages are read on restart.
    * The storage system must enforce immutability for the supplied snapshot paths.
    */
  def manifest(path: String, conf: Configuration): String = {
    val root = new Path(path)
    val files = root.getFileSystem(conf).listFiles(root, true)
    val entries = new java.util.ArrayList[Array[Byte]]()
    val hash = MessageDigest.getInstance("SHA-256")
    while (files.hasNext) {
      val f = files.next()
      require(!f.isSymlink, "Symlinks cannot be pinned")
      val identity = Codec.encode((f.getPath.toString, f.getLen, f.getModificationTime))
      entries.add(hash.digest(identity.getBytes(UTF_8)))
    }
    entries.sort((a, b) => java.util.Arrays.compareUnsigned(a, b))
    entries.forEach(b => hash.update(b))
    hash.digest().map("%02x".format(_)).mkString
  }

  def clean(batch: Batch): Unit = {
    val run = batch.db.retired(batch.retention)
    require(run.matches("ha[0-9a-f]{32}"))
    val conf = SparkHadoopUtil.get.newConfiguration(batch.sparkConf)
    val directory = new Path(batch.checkpoints, run)
    val fs = directory.getFileSystem(conf)
    if (fs.exists(directory)) {
      require(!fs.getFileLinkStatus(directory).isSymlink && fs.delete(directory, true),
        "Failed to remove checkpoint directory")
    }
    println(s"HA CLEANED run=$run")
  }
}

/** _SUCCESS is written last by the pinned Hadoop committer. A previous term's immutable
  * write can be adopted even when its driver died before publishing the SQL pointer.
  */
private[ha] final class OutputJournal(store: RunStore, owner: Owner, step: String, base: String,
    conf: Configuration, last: Boolean) {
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
    fs.exists(success) && fs.getFileStatus(success).isFile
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
