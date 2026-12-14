package com.evolution.kafka.journal.eventual.cassandra

import cats.Id
import com.datastax.oss.driver.api.core.cql.{
  BatchStatement,
  DefaultBatchType,
  PreparedStatement,
  Row,
  SimpleStatement,
  Statement,
}
import com.evolution.scassandra
import com.evolutiongaming.sstream.Stream
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicReference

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

  test("mark the statements as idempotent and set tracing") {
    for {
      trace <- List(true, false)
    } {
      val executed = new AtomicReference(List.empty[Statement[?]])
      val underlying = new CassandraSession[Id] {
        def prepare(query: String): PreparedStatement = sys.error("not expected")
        def execute(statement: Statement[?]): Stream[Id, Row] = {
          executed.updateAndGet(statements => statement :: statements)
          Stream.empty[Id, Row]
        }
        def unsafe: scassandra.CassandraSession[Id] = sys.error("not expected")
      }

      val session = CassandraSession(underlying, trace = trace)
      session.execute(SimpleStatement.newInstance(insert)).toList shouldEqual List.empty
      executed.get().map { statement => (statement.isIdempotent, statement.isTracing) } shouldEqual
        List((java.lang.Boolean.TRUE, trace))
    }
  }
}
