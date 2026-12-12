package org.apache.spark.sql.ha

import org.apache.spark.sql.catalyst.expressions.{Alias, CurrentTimestamp, Literal, Rand}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{OneRowRelation, Project}
import org.junit.Assert._
import org.junit.Test

class QueryTest {
  @Test def requireBoundInputs(): Unit = {
    def validate(sql: String): Unit =
      Driver.validateInputs(CatalystSqlParser.parseQuery(sql), Set("source"))
    validate("SELECT * FROM source")
    validate("SELECT * FROM range(3)")
    Seq("SELECT * FROM other", "SELECT * FROM db.source", "SELECT * FROM parquet.`/unknown`",
      "SELECT * FROM source WHERE id IN (SELECT id FROM other)").foreach { sql =>
      assertThrows(classOf[IllegalArgumentException], () => validate(sql))
    }
  }

  @Test def rejectVolatileFields(): Unit = {
    Driver.checkDeterminism(Project(Seq(Alias(Literal(2), "value")()), OneRowRelation()))
    Seq(CurrentTimestamp(), Rand(99L)).foreach { field =>
      assertThrows(classOf[IllegalArgumentException], () =>
        Driver.checkDeterminism(Project(Seq(Alias(field, "value")()), OneRowRelation())))
    }
  }
}
