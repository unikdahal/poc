package org.apache.kyuubi.engine.spark.operation

import java.nio.file.Files
import java.util.UUID
import scala.collection.JavaConverters._

import org.apache.kyuubi.config.KyuubiConf
import org.apache.kyuubi.config.KyuubiReservedKeys.KYUUBI_OPERATION_HANDLE_KEY
import org.apache.kyuubi.engine.spark.session.SparkSessionImpl
import org.apache.kyuubi.operation.{FetchOrientation, OperationState}
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.ha.{KeyRef, OperationId, RunStore, SqlOperations}
import org.junit.Assert._
import org.junit.Test

class RecoveringKyuubiTest {
  @Test def operationSurvivesBackendReplacement(): Unit = {
    val dir = Files.createTempDirectory("kyuubi-recovery")
    val key = KeyRef.admit(Files.write(dir.resolve("key"), new Array[Byte](32)).toString)
    val url = s"jdbc:h2:mem:${UUID.randomUUID()};DB_CLOSE_DELAY=-1"
    val spark = SparkSession.builder().master("local[2]").appName("kyuubi-test")
      .config("spark.ui.enabled", "false").config("spark.sql.warehouse.dir", dir.toString)
      .config("spark.sql.extensions", "org.apache.spark.sql.ha.HAExtensions").getOrCreate()
    val handle = UUID.randomUUID()
    val overlay = Map(KYUUBI_OPERATION_HANDLE_KEY -> handle.toString)
    def open(size: Int): org.apache.spark.sql.ha.ArrowResult = {
      val service = new SqlOperations(spark, id => new RunStore(url, id), key,
        dir.resolve("objects").toString, "tests")
      val backend = new RecoveringBackendService(spark, _ => "tenant" -> service)
      backend.initialize(new KyuubiConf(false))
      try {
        val manager = backend.sessionManager
        val session = new SparkSessionImpl(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V10,
          "alice", "", "127.0.0.1", Map.empty, manager, spark.newSession())
        val denied = manager.operationManager.newExecuteStatementOperation(session,
          "SELECT 'private_sentinel_812', (", Map(KYUUBI_OPERATION_HANDLE_KEY ->
            UUID.randomUUID().toString), false, 0L)
        try {
          val rejected = assertThrows(classOf[org.apache.kyuubi.KyuubiSQLException], () => denied.run())
          assertFalse(rejected.getMessage.contains("private_sentinel_812"))
          assertTrue(rejected.getMessage.contains("Recoverable SQL operation failed"))
          assertEquals(OperationState.ERROR, denied.getStatus.state)
        } finally denied.close()
        val op = manager.operationManager.newExecuteStatementOperation(session,
          "SELECT id FROM range(0,5000,1,1)", overlay, false, 0L)
        try {
          assertNotEquals(handle, op.getHandle.identifier)
          op.run()
          assertEquals(OperationState.FINISHED, op.getStatus.state)
          val first = op.getNextRowSet(FetchOrientation.FETCH_NEXT, size)
          assertEquals((0L until size.toLong).toVector,
            first.getResults.getColumns.get(0).getI64Val.getValues.asScala.map(_.longValue).toVector)
          val result = service.resume(OperationId("tenant", "alice", handle))
          assertEquals(5000L, result.rows)
          result
        } finally op.close()
      } finally backend.stop()
    }
    try {
      val original = open(19)
      // Replacing the backend loses its in-memory iterator. Replaying the same
      // handle must return the identical UUID objects and complete Thrift rows.
      assertEquals(original, open(5000))
    } finally {
      spark.stop()
      org.apache.hadoop.fs.FileSystem.getLocal(new org.apache.hadoop.conf.Configuration())
        .delete(new org.apache.hadoop.fs.Path(dir.toUri), true)
    }
  }
}
