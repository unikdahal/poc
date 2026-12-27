package org.apache.spark.sql.ha

import java.io.{ByteArrayInputStream, InputStream, SequenceInputStream}
import java.nio.ByteBuffer
import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/** A bounded copy of the exact encrypted packet sent to Celeborn. The direct
  * buffer is borrowed. It cannot escape the native callback. */
private[ha] final case class CapturedBlock(reducer: Int, packet: Array[Byte])

private[ha] final class MapCapture(limit: Int) {
  require(limit >= 0 && limit <= InlineArchive.Max)
  private var remaining = limit
  private var blocks = if (limit == 0) None else Some(ArrayBuffer.empty[CapturedBlock])

  def add(reducer: Int, packet: ByteBuffer): Unit = {
    offer(reducer, packet)(_ => ())
    ()
  }

  def offer(reducer: Int, packet: ByteBuffer)(spill: CapturedBlock => Unit): Boolean =
    reserve(reducer, packet.remaining())(spill).exists { target =>
      target.put(packet.duplicate())
      true
    }

  // A direct writer can encrypt straight into its result array. There is
  // one producer under the pusher lock. Only a successful finish publishes
  // these bytes. On first overflow hand off the entire completed prefix.
  def reserve(reducer: Int, size: Int)(spill: CapturedBlock => Unit): Option[ByteBuffer] = {
    require(size > 0)
    blocks.flatMap { list =>
      if (size > remaining || list.length >= 256) {
        blocks = None
        list.foreach(spill)
        None
      } else {
        val bytes = new Array[Byte](size)
        list += CapturedBlock(reducer, bytes)
        remaining -= size
        Some(ByteBuffer.wrap(bytes))
      }
    }
  }

  def result: Option[Array[CapturedBlock]] = blocks.map(_.toArray)
}

private[ha] object InlineArchive {
  val Max = 1024 * 1024

  def open(packets: Iterator[Array[Byte]]): InputStream = {
    val sources = packets.map[InputStream](bytes => new ByteArrayInputStream(bytes))
    new SequenceInputStream(sources.asJavaEnumeration)
  }

  // Reserve at most 1/16 of Spark's task-result budget. Never scale the
  // allowance with partition count, range parallelism or total input bytes.
  def perMap(limit: Long, maxResult: Long, maps: Int, reducers: Int, ranges: Int): Int = {
    require(limit >= 0 && limit <= Max && maxResult >= 0 && maps > 0 && reducers > 0)
    if (ranges != 1 || maps > 64 || reducers > 128 || (maxResult > 0 && maxResult < 16L * Max)) 0
    else (limit / maps).toInt
  }
}

/** Only the Spark result handler appends. A single missing receipt discards
  * the entire optimization and the archive is read back from the workers. */
private[ha] final class InlineArchive(maps: Int, reducers: Int, perMap: Int) {
  require(perMap > 0 && maps <= 64 && reducers <= 128 && maps.toLong * perMap <= InlineArchive.Max)
  private val packets = Array.fill(reducers)(ArrayBuffer.empty[Array[Byte]])
  private var count = 0
  private var complete = true

  def accept(receipt: Receipt): Unit = {
    receipt.blocks match {
      case None =>
        complete = false
        packets.foreach(_.clear())
      case Some(blocks) =>
        require(blocks.length <= 256 && blocks.iterator.map(_.packet.length.toLong).sum <= perMap)
        blocks.foreach { block =>
          require(block.reducer >= 0 && block.reducer < reducers && block.packet.nonEmpty)
          if (complete) packets(block.reducer) += block.packet
        }
        count += 1
    }
  }

  def ready: Boolean = complete && count == maps

  def open(reducer: Int): InputStream = {
    require(ready)
    InlineArchive.open(packets(reducer).iterator)
  }

  def slice(reducer: Int): Array[Array[Byte]] = {
    require(ready)
    packets(reducer).toArray
  }
}
