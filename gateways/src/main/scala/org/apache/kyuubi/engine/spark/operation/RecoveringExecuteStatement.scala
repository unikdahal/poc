package org.apache.kyuubi.engine.spark.operation

import org.apache.kyuubi.operation.{IterableFetchIterator, OperationHandle, OperationState}
import org.apache.kyuubi.session.Session
import org.apache.spark.sql.Row
import org.apache.spark.sql.ha.{OperationId, SqlOperations}
import org.apache.spark.sql.types.{DataType, StructType}

/** For trusted read-only SQL routed by the engine's operation factory. The
  * frontend preserves the Kyuubi operation handle across engine replacement. */
final class RecoveringExecuteStatement(session: Session, sql: String, async: Boolean,
    timeout: Long, op: OperationHandle, id: OperationId, service: SqlOperations)
  extends ExecuteStatement(session, sql, async, timeout, true, op) {

  override def redactedStatement: String = "Recoverable SQL statement"

  // Kyuubi otherwise serializes the entire Spark exception and its causes
  // into the Thrift status, including parser text, object keys and JDBC URLs.
  // Cover both execution and inherited getNextRowSetInternal failures.
  override protected def onError(cancel: Boolean): PartialFunction[Throwable, Unit] = {
    case _: Throwable =>
      super.onError(cancel)(new IllegalStateException("Recoverable SQL operation failed"))
  }

  override protected def executeStatement(): Unit = try {
    withLocalProperties {
      setState(OperationState.RUNNING)
      addOperationListener()
      val (resultSet, start) = service.executeForDelivery(id, statement)
      val schema = DataType.fromJson(resultSet.schema).asInstanceOf[StructType]
      result = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
      iter = new IterableFetchIterator[Row](new Iterable[Row] {
        override def iterator: Iterator[Row] =
          resultSet.pages.indices.iterator.drop(start).flatMap(n => service.deliveryRows(id, n))
      })
      setCompiledStateIfNeeded()
      setState(OperationState.FINISHED)
    }
  } catch onError(cancel = true)
  finally shutdownTimeoutMonitor()

  override def cancel(): Unit = try service.cancel(id) finally super.cancel()
}

/** Install on a SELECT-only engine. The trusted server resolves policy and tenant
  * from the authenticated session and must forward its own stable operation id. */
final class RecoveringOperationManager(resolve: Session => (String, SqlOperations))
    extends SparkSQLOperationManager() {
  override def newExecuteStatementOperation(session: Session, statement: String,
      confOverlay: Map[String, String], runAsync: Boolean, queryTimeout: Long)
      : org.apache.kyuubi.operation.Operation = {
    import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_OPERATION_HANDLE_KEY
    val handle = confOverlay.get(KYUUBI_OPERATION_HANDLE_KEY).map(OperationHandle.apply)
      .getOrElse(throw new IllegalArgumentException("A stable Kyuubi operation handle is required"))
    val (tenant, service) = resolve(session)
    // Never put a caller-chosen UUID into Kyuubi's engine-wide operation map.
    // Only the authenticated request namespace is stable across connections.
    val id = OperationId(tenant, session.user, handle.identifier)
    addOperation(new RecoveringExecuteStatement(session, statement, runAsync, queryTimeout,
      OperationHandle(), id, service))
  }
}

final class RecoveringSessionManager(spark: org.apache.spark.sql.SparkSession,
    resolve: Session => (String, SqlOperations))
    extends org.apache.kyuubi.engine.spark.session.SparkSQLSessionManager(spark) {
  override val operationManager = new RecoveringOperationManager(resolve)
}

/** The embedded engine supplies this implementation at backend construction. */
final class RecoveringBackendService(spark: org.apache.spark.sql.SparkSession,
    resolve: Session => (String, SqlOperations))
    extends org.apache.kyuubi.engine.spark.SparkSQLBackendService(spark) {
  override val sessionManager = new RecoveringSessionManager(spark, resolve)
}
