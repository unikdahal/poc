package org.apache.spark.sql.ha

import java.io.ByteArrayInputStream
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.util.{Collections, UUID}
import java.util.concurrent.{Executor, RejectedExecutionException, SynchronousQueue, ThreadPoolExecutor, TimeUnit}
import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import com.google.protobuf.{Any => ProtoAny, ByteString, InvalidProtocolBufferException}
import org.apache.arrow.flight._
import org.apache.arrow.flight.FlightProducer.{CallContext, ServerStreamListener, StreamListener}
import org.apache.arrow.flight.impl.Flight
import org.apache.arrow.flight.sql.impl.FlightSql.{ActionCancelQueryRequest, ActionCancelQueryResult, CommandStatementQuery, TicketStatementQuery}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.{VectorLoader, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.ReadChannel
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.spark.sql.types.{DataType, StructType}
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.ThreadUtils

/** One read-only statement, one stream. Resolve the authenticated peer on every RPC,
  * including actions and DoGet calls made on a replacement server. */
final class RecoveryFlightProducer(resolve: String => RecoveryFlightProducer.Session,
    allocator: BufferAllocator, requestId: CallContext => UUID,
    streams: Executor = RecoveryFlightProducer.streams) extends NoOpFlightProducer {
  import RecoveryFlightProducer._

  def this(operations: SqlOperations, tenant: String, allocator: BufferAllocator,
      requestId: CallContext => UUID) =
    this(_ => RecoveryFlightProducer.Session(tenant, operations), allocator, requestId,
      RecoveryFlightProducer.streams)

  private def authenticated(ctx: CallContext): (String, Session) = {
    val principal = Option(ctx.peerIdentity()).filter(s =>
      s.trim.nonEmpty && !s.trim.equalsIgnoreCase("anonymous"))
      .getOrElse(throw CallStatus.UNAUTHENTICATED.toRuntimeException)
    if (ctx.isCancelled) throw CallStatus.CANCELLED.toRuntimeException
    principal -> resolve(principal)
  }

  override def getFlightInfo(ctx: CallContext, descriptor: FlightDescriptor): FlightInfo = {
    try {
      val (principal, session) = authenticated(ctx)
      if (!descriptor.isCommand) throw CallStatus.UNIMPLEMENTED.toRuntimeException
      val command = ProtoAny.parseFrom(descriptor.getCommand)
      if (!command.is(classOf[CommandStatementQuery])) throw CallStatus.UNIMPLEMENTED.toRuntimeException
      val statement = command.unpack(classOf[CommandStatementQuery])
      if (statement.hasTransactionId) throw CallStatus.UNIMPLEMENTED.toRuntimeException
      val id = OperationId(session.tenant, principal, requestId(ctx))
      val result = session.operations.executeRegistered(id, statement.getQuery)
      info(descriptor, id, result, None)
    } catch {
      case NonFatal(e) => throw failure(e)
    }
  }

  override def getStream(ctx: CallContext, ticket: Ticket, listener: ServerStreamListener): Unit = {
    try {
      val (principal, session) = authenticated(ctx)
      val read = decode(ticket.getBytes)
      val id = OperationId(session.tenant, principal, read.handle)
      val ready = new FlightReadiness(listener)
      // The gRPC callbacks that signal readiness are serialized with getStream.
      // Return to gRPC before waiting, and capture identity on the RPC thread.
      streams.execute(new Runnable {
        override def run(): Unit = try {
          if (!listener.isCancelled) {
            write(session.operations, id, read, listener, ready)
            if (!listener.isCancelled) listener.completed()
          }
        } catch {
          case _: InterruptedException =>
            Thread.currentThread.interrupt()
            if (!listener.isCancelled) listener.error(CallStatus.CANCELLED.toRuntimeException)
          case NonFatal(e) => if (!listener.isCancelled) listener.error(failure(e))
        }
      })
    } catch {
      case NonFatal(e) => listener.error(failure(e))
    }
  }

  private def write(ops: SqlOperations, id: OperationId, read: Read,
      listener: ServerStreamListener, ready: FlightReadiness): Unit = {
    val result = ops.resume(id)
    val end = read.mode match {
      case Legacy =>
        require(read.first >= 0 && read.first < result.pages.size)
        read.first + 1
      case Resume =>
        require(read.first == ops.acknowledged(id) && read.first <= result.pages.size)
        result.pages.size
      case Full => result.pages.size
    }
    val root = VectorSchemaRoot.create(schema(result), allocator)
    try {
      val loader = new VectorLoader(root)
      if (listener.isCancelled) return
      listener.start(root)
      var index = read.first
      while (index < end && ready.awaitReady()) {
        // Each Spark IPC page contains exactly one record batch. Load its buffers
        // into the root already bound to Flight, without converting through rows.
        val page = ops.fetch(id, index)
        if (listener.isCancelled) return
        val in = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(page)))
        try {
          require(MessageSerializer.deserializeSchema(in) == root.getSchema)
          val batch = MessageSerializer.deserializeRecordBatch(in, allocator)
          try {
            require(batch.getLength.toLong == result.pages(index).rows)
            loader.load(batch)
          } finally batch.close()
          require(MessageSerializer.readMessage(in) == null)
        } finally in.close()
        if (!ready.awaitReady()) return
        listener.putNext()
        root.clear()
        index += 1
      }
    } finally root.close()
  }

  override def doAction(ctx: CallContext, action: Action, listener: StreamListener[Result]): Unit = {
    try {
      val (principal, session) = authenticated(ctx)
      val ops = session.operations
      def id(handle: UUID): OperationId = OperationId(session.tenant, principal, handle)
      def body(size: Int): ByteBuffer = {
        if (action.getBody.length != size) throw CallStatus.INVALID_ARGUMENT.toRuntimeException
        ByteBuffer.wrap(action.getBody)
      }
      val response = action.getType match {
        case Lookup =>
          val operation = id(uuid(body(16)))
          val result = ops.recover(operation)
          val first = ops.acknowledged(operation)
          val descriptor = FlightDescriptor.path("ha", operation.handle.toString)
          val encoded = info(descriptor, operation, result, Some(first)).serialize()
          ByteBuffer.allocate(4 + encoded.remaining()).putInt(first).put(encoded).array()
        case Ack =>
          val bytes = body(20)
          val next = ops.acknowledge(id(uuid(bytes)), bytes.getInt())
          ByteBuffer.allocate(4).putInt(next).array()
        case Cancel =>
          ops.cancel(id(uuid(body(16))))
          Array.emptyByteArray
        case "CancelQuery" =>
          // FlightInfo is issued only after publication. Never report that a
          // completed operation was cancelled, or discard its durable pages.
          val request = ProtoAny.parseFrom(action.getBody).unpack(classOf[ActionCancelQueryRequest])
          val query = Flight.FlightInfo.parseFrom(request.getInfo)
          require(query.getEndpointCount == 1)
          val read = decode(query.getEndpoint(0).getTicket.getTicket.toByteArray)
          ops.resume(id(read.handle))
          ProtoAny.pack(ActionCancelQueryResult.newBuilder()
            .setResult(ActionCancelQueryResult.CancelResult.CANCEL_RESULT_NOT_CANCELLABLE)
            .build()).toByteArray
        case _ => throw CallStatus.UNIMPLEMENTED.toRuntimeException
      }
      listener.onNext(new Result(response))
      listener.onCompleted()
    } catch {
      case NonFatal(e) => listener.onError(failure(e))
    }
  }

  override def listActions(ctx: CallContext, listener: StreamListener[ActionType]): Unit = {
    try {
      authenticated(ctx)
      listener.onNext(new ActionType(Lookup, "Recover a UUID and return cursor plus FlightInfo"))
      listener.onNext(new ActionType(Ack, "Acknowledge a UUID and absolute page number"))
      listener.onNext(new ActionType(Cancel, "Request cancellation by UUID"))
      listener.onNext(new ActionType("CancelQuery", "Check cancellation of a published FlightInfo"))
      listener.onCompleted()
    } catch {
      case NonFatal(e) => listener.onError(failure(e))
    }
  }
}

object RecoveryFlightProducer {
  final case class Session(tenant: String, operations: SqlOperations)
  val Lookup = "ha.lookup.v1"
  val Ack = "ha.ack.v1"
  val Cancel = "ha.cancel.v1"
  val RequestHeader = "x-ha-request-id"

  // Process-wide cap with no backlog of parked streams. Embedders may instead
  // supply their own bounded executor with rejection on saturation.
  private val streams = new ThreadPoolExecutor(0, 16, 30L, TimeUnit.SECONDS,
    new SynchronousQueue[Runnable](), ThreadUtils.namedThreadFactory("ha-flight-read"))

  final class Request private[ha] (val handle: UUID) extends FlightServerMiddleware {
    override def onBeforeSendingHeaders(headers: CallHeaders): Unit = ()
    override def onCallCompleted(status: CallStatus): Unit = ()
    override def onCallErrored(error: Throwable): Unit = ()
  }
  val RequestKey = FlightServerMiddleware.Key.of[Request](RequestHeader)
  object Requests extends FlightServerMiddleware.Factory[Request] {
    override def onCallStarted(info: CallInfo, headers: CallHeaders, ctx: RequestContext): Request = {
      val values = Option(headers.getAll(RequestHeader)).toSeq.flatMap(_.asScala)
      val handle = if (values.isEmpty) UUID.randomUUID() else {
        val parsed = scala.util.Try(UUID.fromString(values.head)).toOption
        if (values.size != 1 || !parsed.exists(_.toString.equalsIgnoreCase(values.head)))
          throw CallStatus.INVALID_ARGUMENT.toRuntimeException
        parsed.get
      }
      new Request(handle)
    }
  }
  def requestId(ctx: CallContext): UUID =
    Option(ctx.getMiddleware(RequestKey)).map(_.handle)
      .getOrElse(throw CallStatus.INTERNAL.withDescription("Missing request middleware").toRuntimeException)

  private val Legacy: Byte = 0
  private val Full: Byte = 1
  private val Resume: Byte = 2
  private case class Read(handle: UUID, mode: Byte, first: Int)
  private def uuid(bytes: ByteBuffer): UUID = new UUID(bytes.getLong(), bytes.getLong())

  private def decode(ticket: Array[Byte]): Read = {
    val bytes = ProtoAny.parseFrom(ticket).unpack(classOf[TicketStatementQuery])
      .getStatementHandle.asReadOnlyByteBuffer()
    // Continue to honor the old 20-byte single-page ticket during upgrades.
    bytes.remaining() match {
      case 20 => Read(uuid(bytes), Legacy, bytes.getInt())
      case 21 =>
        val mode = bytes.get()
        val read = Read(uuid(bytes), mode, bytes.getInt())
        require((mode == Full && read.first == 0) || (mode == Resume && read.first >= 0))
        read
      case _ => throw CallStatus.INVALID_ARGUMENT.toRuntimeException
    }
  }

  private def schema(result: ArrowResult) = ArrowUtils.toArrowSchema(
    DataType.fromJson(result.schema).asInstanceOf[StructType], result.timeZone, false, false)

  private def info(descriptor: FlightDescriptor, id: OperationId, result: ArrowResult,
      cursor: Option[Int]): FlightInfo = {
    val first = cursor.getOrElse(0)
    require(first >= 0 && first <= result.pages.size)
    val bytes = ByteBuffer.allocate(21).put(if (cursor.isDefined) Resume else Full)
      .putLong(id.handle.getMostSignificantBits).putLong(id.handle.getLeastSignificantBits)
      .putInt(first).array()
    val ticket = TicketStatementQuery.newBuilder().setStatementHandle(ByteString.copyFrom(bytes)).build()
    val endpoint = new FlightEndpoint(new Ticket(ProtoAny.pack(ticket).toByteArray))
    new FlightInfo(schema(result), descriptor, Collections.singletonList(endpoint), -1L,
      result.pages.iterator.drop(first).map(_.rows).sum)
  }

  private def failure(e: Throwable): FlightRuntimeException = e match {
    case f: FlightRuntimeException => f
    case _: InvalidProtocolBufferException => CallStatus.INVALID_ARGUMENT.toRuntimeException
    case _: IllegalArgumentException | _: IndexOutOfBoundsException => CallStatus.NOT_FOUND.toRuntimeException
    case _: RejectedExecutionException | _: java.sql.SQLTransientException =>
      CallStatus.UNAVAILABLE.toRuntimeException
    case _ => CallStatus.INTERNAL.withDescription("Operation failed").toRuntimeException
  }
}

private[ha] final class FlightReadiness(listener: ServerStreamListener, timeoutMs: Long = 30000L) {
  private val wake = new Runnable {
    override def run(): Unit = FlightReadiness.this.synchronized { FlightReadiness.this.notifyAll() }
  }
  listener.setOnReadyHandler(wake)
  listener.setOnCancelHandler(wake)

  def awaitReady(): Boolean = synchronized {
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs)
    while (!listener.isCancelled && !listener.isReady) {
      val remaining = deadline - System.nanoTime()
      if (remaining <= 0) throw CallStatus.TIMED_OUT.withDescription("Slow consumer").toRuntimeException
      TimeUnit.NANOSECONDS.timedWait(this, remaining)
    }
    !listener.isCancelled
  }
}
