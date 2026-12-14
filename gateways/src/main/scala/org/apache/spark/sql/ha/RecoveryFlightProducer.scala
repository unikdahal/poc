package org.apache.spark.sql.ha

import java.io.ByteArrayInputStream
import java.nio.ByteBuffer
import java.util.UUID
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.google.protobuf.{Any => ProtoAny, ByteString}
import org.apache.arrow.flight._
import org.apache.arrow.flight.FlightProducer.{CallContext, ServerStreamListener}
import org.apache.arrow.flight.sql.impl.FlightSql.{CommandStatementQuery, TicketStatementQuery}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.ArrowStreamReader
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.sql.util.ArrowUtils

/** Read-only Flight SQL statement surface. Issue one independently replayable
  * endpoint per IPC page. The identity comes from authenticated server middleware,
  * never from the ticket. A stable request UUID can be supplied by middleware. */
final class RecoveryFlightProducer(operations: SqlOperations, tenant: String,
    allocator: BufferAllocator, requestId: CallContext => UUID) extends NoOpFlightProducer {
  private def identity(ctx: CallContext, handle: UUID): OperationId = {
    val principal = Option(ctx.peerIdentity()).filter(s => s.nonEmpty && s != "anonymous")
      .getOrElse(throw CallStatus.UNAUTHENTICATED.toRuntimeException)
    OperationId(tenant, principal, handle)
  }

  override def getFlightInfo(ctx: CallContext, descriptor: FlightDescriptor): FlightInfo = {
    if (!descriptor.isCommand) throw CallStatus.UNIMPLEMENTED.toRuntimeException
    val command = ProtoAny.parseFrom(descriptor.getCommand)
    if (!command.is(classOf[CommandStatementQuery])) throw CallStatus.UNIMPLEMENTED.toRuntimeException
    val statement = command.unpack(classOf[CommandStatementQuery])
    if (statement.hasTransactionId) throw CallStatus.UNIMPLEMENTED.toRuntimeException
    val handle = requestId(ctx)
    val result = operations.execute(identity(ctx, handle), statement.getQuery)
    val schema = ArrowUtils.toArrowSchema(
      DataType.fromJson(result.schema).asInstanceOf[StructType], result.timeZone, false, false)
    val endpoints = result.pages.indices.map { index =>
      val bytes = ByteBuffer.allocate(20).putLong(handle.getMostSignificantBits)
        .putLong(handle.getLeastSignificantBits).putInt(index).array()
      val ticket = TicketStatementQuery.newBuilder()
        .setStatementHandle(ByteString.copyFrom(bytes)).build()
      new FlightEndpoint(new Ticket(ProtoAny.pack(ticket).toByteArray))
    }
    new FlightInfo(schema, descriptor, endpoints.asJava, -1L, result.rows)
  }

  override def getStream(ctx: CallContext, ticket: Ticket, listener: ServerStreamListener): Unit = {
    try {
      val payload = ProtoAny.parseFrom(ticket.getBytes).unpack(classOf[TicketStatementQuery])
        .getStatementHandle.asReadOnlyByteBuffer()
      require(payload.remaining() == 20)
      val id = identity(ctx, new UUID(payload.getLong(), payload.getLong()))
      val index = payload.getInt()
      val page = operations.fetch(id, index)
      val reader = new ArrowStreamReader(new ByteArrayInputStream(page), allocator)
      try {
        listener.start(reader.getVectorSchemaRoot)
        while (!listener.isCancelled && reader.loadNextBatch()) listener.putNext()
        if (!listener.isCancelled) listener.completed()
      } finally reader.close()
    } catch {
      case e: FlightRuntimeException => listener.error(e)
      case _: IllegalArgumentException | _: IndexOutOfBoundsException =>
        listener.error(CallStatus.NOT_FOUND.toRuntimeException)
      case NonFatal(_) => listener.error(CallStatus.INTERNAL.withDescription("Result read failed")
        .toRuntimeException)
    }
  }
}
