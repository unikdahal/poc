package org.apache.spark.sql.ha

import java.io.OutputStream
import java.nio.channels.{Channels, FileChannel}
import java.nio.file.{Files, FileSystems, StandardOpenOption}
import java.nio.file.attribute.PosixFilePermissions
import java.util.EnumSet

import org.apache.hadoop.fs.{FileSystem, LocalFileSystem, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission

/** Scope NIO creation to new checkpoint objects on the stock local filesystem.
  * Hadoop still creates the directory tree, writes .crc sidecars, buffers and
  * counts the output. With no libhadoop its default permission setter launches
  * a separate chmod process for each new parent, payload and sidecar. */
private[ha] object LocalCheckpoint {
  private val posix = FileSystems.getDefault.supportedFileAttributeViews.contains("posix")

  def standard(fs: FileSystem): Boolean = fs.getClass == classOf[LocalFileSystem] &&
    fs.asInstanceOf[LocalFileSystem].getRaw.getClass == classOf[RawLocalFileSystem]

  def withWriter[A](fs: FileSystem)(body: FileSystem => A): A = {
    if (!posix || !standard(fs)) return body(fs)

    // No change to Hadoop's global filesystem cache, other consumers or
    // configured filesystem subclasses. Use the resolved FS's effective config.
    RunStore.use(new LocalFileSystem(new ExclusiveFiles)) { writer =>
      writer.initialize(fs.getUri, fs.getConf)
      writer.setConf(fs.getConf)
      writer.setWorkingDirectory(fs.getWorkingDirectory)
      body(writer)
    }
  }

  private final class ExclusiveFiles extends RawLocalFileSystem {
    override def setPermission(path: Path, mode: FsPermission): Unit = {
      Files.setPosixFilePermissions(pathToFile(path).toPath, PosixFilePermissions.fromString(mode.toString))
    }

    override protected def createOutputStreamWithMode(path: Path, append: Boolean,
        permission: FsPermission): OutputStream = {
      require(!append, "Checkpoint keys are immutable")
      val mode = Option(permission).getOrElse(FsPermission.getFileDefault)
        .applyUMask(FsPermission.getUMask(getConf))
      val file = pathToFile(path).toPath
      val attrs = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString(mode.toString))
      val channel = FileChannel.open(file,
        EnumSet.of(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), attrs)
      try {
        // The process umask can further restrict creation. Match Hadoop's
        // configured mode exactly, including on a shared POSIX volume.
        setPermission(path, mode)
        Channels.newOutputStream(channel)
      } catch {
        case t: Throwable => RunStore.preserve(t)(channel.close()); throw t
      }
    }
  }
}
