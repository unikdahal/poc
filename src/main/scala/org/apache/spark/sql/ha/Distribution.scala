package org.apache.spark.sql.ha

import java.io.File
import java.nio.file.{Files, Paths}
import java.security.MessageDigest

/** Exercise the same bundled JNI library and classpath the driver and executors use. */
object CometPreflight {
  def main(args: Array[String]): Unit = {
    require(org.apache.comet.NativeBase.isLoaded(), "Comet native library did not load")
    val tzdata = org.apache.comet.NativeBase.getTzdataVersion()
    require(tzdata.nonEmpty, "Missing Comet native timezone data")
    println(s"HA COMET JNI loaded arch=${sys.props("os.arch")} tzdata=$tzdata")
  }
}

private[ha] object Distribution {
  lazy val identity: String = {
    require(Runtime.version().feature() == 17, "Use the same JDK 17 release on each driver")
    val buffer = new Array[Byte](128 * 1024)
    val artifacts = sys.props("java.class.path").split(File.pathSeparator).map { entry =>
      val path = Paths.get(entry)
      require(Files.isRegularFile(path), s"Expected a packaged jar at $path")
      val sha = MessageDigest.getInstance("SHA-256")
      val in = Files.newInputStream(path)
      try {
        var n = in.read(buffer)
        while (n >= 0) {
          sha.update(buffer, 0, n)
          n = in.read(buffer)
        }
      } finally in.close()
      (path.getFileName.toString, sha.digest().map("%02x".format(_)).mkString)
    }
    Digest(Codec.encode((sys.props("java.runtime.version"), artifacts)))
  }
}
