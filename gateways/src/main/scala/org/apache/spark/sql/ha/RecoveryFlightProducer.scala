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

  // Single-use plans have no stored rows. Bind the authenticated identity and the
  // exact server-side policy instance, so a policy replacement invalidates the plan.
  private val pending = com.google.common.cache.CacheBuilder.newBuilder()
    .maximumSize(32).expireAfterWrite(30L, TimeUnit.SECONDS)
    .build[OperationId, (DurableOperations, org.apache.spark.sql.DataFrame)]()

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
      val automatic = Option(ctx.getMiddleware(RequestKey)).exists(r =>
        !r.supplied && r.handle == id.handle)
      val plan = session.operations match {
        case local: SqlOperations if automatic => local.interactive(id, statement.getQuery)
        case _ => None
      }
      plan match {
        case Some(data) =>
          val response = flightInfo(descriptor, id, Provisional, 0, frameSchema(data), -1L)
          pending.put(id, session.operations -> data)
          response
        case None =>
          val (result, next) = session.operations.submit(id, statement.getQuery)
          info(descriptor, id, result, next)
      }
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

  private def write(ops: DurableOperations, id: OperationId, read: Read,
      listener: ServerStreamListener, ready: FlightReadiness): Unit = {
    val plan = if (read.mode == Provisional) {
      val (bound, data) = Option(pending.asMap().remove(id)).getOrElse(
        throw CallStatus.UNAVAILABLE.withDescription("Resubmit provisional query").toRuntimeException)
      require(bound eq ops)
      Some(data)
    } else None
    val result = if (plan.isDefined) None else {
      val (published, next) = ops.delivery(id)
      if (read.mode == Legacy) require(read.first >= next && read.first < published.pages.size)
      else require(read.first == next && read.first <= published.pages.size)
      Some(published)
    }
    val format = plan.map(frameSchema).getOrElse(schema(result.get))
    val root = VectorSchemaRoot.create(format, allocator)
    try {
      val loader = new VectorLoader(root)
      if (listener.isCancelled) return
      listener.start(root)
      def check(): Unit = if (!ready.awaitReady()) throw CallStatus.CANCELLED.toRuntimeException
      def send(page: Array[Byte], rows: Long): Unit = {
        check()
        val in = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(page)))
        try {
          require(MessageSerializer.deserializeSchema(in) == root.getSchema)
          val batch = MessageSerializer.deserializeRecordBatch(in, allocator)
          try {
            require(batch.getLength.toLong == rows)
            loader.load(batch)
          } finally batch.close()
          require(MessageSerializer.readMessage(in) == null)
        } finally in.close()
        check()
        listener.putNext()
        root.clear()
      }
      plan match {
        case Some(data) =>
          ops match {
            case local: SqlOperations =>
              local.deliver(id, data, () => check())(batch => send(batch.ipc, batch.rows))
            case _ => throw CallStatus.UNAVAILABLE.toRuntimeException
          }
        case None =>
          val pages = result.get.pages
          val end = if (read.mode == Legacy) read.first + 1 else pages.size
          var index = read.first
          while (index < end && ready.awaitReady()) {
            send(ops.readPage(id, index, deliveryOnly = true), pages(index).rows)
            index += 1
          }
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
          val (result, first) = ops.recoverPosition(operation)
          val descriptor = FlightDescriptor.path("ha", operation.handle.toString)
          val encoded = info(descriptor, operation, result, first).serialize()
          ByteBuffer.allocate(4 + encoded.remaining()).putInt(first).put(encoded).array()
        case Cursor =>
          val (result, next) = ops.delivery(id(uuid(body(16))))
          val out = ByteBuffer.allocate(8 + 4 * (result.pages.size - next))
            .putInt(next).putInt(result.pages.size)
          result.pages.iterator.drop(next).foreach(p => out.putInt(Math.toIntExact(p.rows)))
          out.array()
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
      listener.onNext(new ActionType(Cursor, "Read the next page, total pages and remaining page sizes"))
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
  final case class Session(tenant: String, operations: DurableOperations)
  val Lookup = "ha.lookup.v1"
  val Cursor = "ha.cursor.v1"
  val Ack = "ha.ack.v1"
  val Cancel = "ha.cancel.v1"
  val RequestHeader = "x-ha-request-id"

  // Process-wide cap with no backlog of parked streams. Embedders may instead
  // supply their own bounded executor with rejection on saturation.
  private val streams = new ThreadPoolExecutor(0, 16, 30L, TimeUnit.SECONDS,
    new SynchronousQueue[Runnable](), ThreadUtils.namedThreadFactory("ha-flight-read"))

  final class Request private[ha] (val handle: UUID, val supplied: Boolean) extends FlightServerMiddleware {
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
      new Request(handle, values.nonEmpty)
    }
  }
  def requestId(ctx: CallContext): UUID =
    Option(ctx.getMiddleware(RequestKey)).map(_.handle)
      .getOrElse(throw CallStatus.INTERNAL.withDescription("Missing request middleware").toRuntimeException)

  private val Legacy: Byte = 0
  private val Full: Byte = 1
  private val Resume: Byte = 2
  private val Provisional: Byte = 3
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
        require(((mode == Full || mode == Provisional) && read.first == 0) || (mode == Resume && read.first >= 0))
        read
      case _ => throw CallStatus.INVALID_ARGUMENT.toRuntimeException
    }
  }

  private def schema(result: ArrowResult) = ArrowUtils.toArrowSchema(
    DataType.fromJson(result.schema).asInstanceOf[StructType], result.timeZone, false, false)

  private def frameSchema(data: org.apache.spark.sql.DataFrame) = ArrowUtils.toArrowSchema(
    data.schema, data.sparkSession.sessionState.conf.sessionLocalTimeZone, false, false)

  private def info(descriptor: FlightDescriptor, id: OperationId, result: ArrowResult,
      first: Int): FlightInfo = {
    require(first >= 0 && first <= result.pages.size)
    flightInfo(descriptor, id, Resume, first, schema(result), result.pages.iterator.drop(first).map(_.rows).sum)
  }

  private def flightInfo(descriptor: FlightDescriptor, id: OperationId, mode: Byte, first: Int,
      format: org.apache.arrow.vector.types.pojo.Schema, rows: Long): FlightInfo = {
    val bytes = ByteBuffer.allocate(21).put(mode)
      .putLong(id.handle.getMostSignificantBits).putLong(id.handle.getLeastSignificantBits)
      .putInt(first).array()
    val ticket = TicketStatementQuery.newBuilder().setStatementHandle(ByteString.copyFrom(bytes)).build()
    val endpoint = new FlightEndpoint(new Ticket(ProtoAny.pack(ticket).toByteArray))
    new FlightInfo(format, descriptor, Collections.singletonList(endpoint), -1L, rows)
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
