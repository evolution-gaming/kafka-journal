package com.evolution.kafka.journal.eventual.cassandra

import com.datastax.oss.driver.api.core.cql.{BatchStatement, DefaultBatchType, SimpleStatement}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class CassandraSessionSpec extends AnyFunSuite with Matchers {

  private val insert = "INSERT INTO table (id, value) VALUES (?, ?)"

  test("describe a simple statement by its query without the values") {
    val statement = SimpleStatement.newInstance(insert, "secret-id", "secret-value")
    CassandraSession.describe(statement) shouldEqual insert
  }

  test("describe a batch by its distinct queries without the values") {
    val statement = BatchStatement
      .builder(DefaultBatchType.LOGGED)
      .addStatement(SimpleStatement.newInstance(insert, "secret-id-1", "secret-value-1"))
      .addStatement(SimpleStatement.newInstance(insert, "secret-id-2", "secret-value-2"))
      .addStatement(SimpleStatement.newInstance("DELETE FROM table WHERE id = ?", "secret-id-3"))
      .build()
    CassandraSession.describe(statement) shouldEqual
      s"LOGGED batch of 3 statements: $insert; DELETE FROM table WHERE id = ?"
  }
}
