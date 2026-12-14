package com.evolution.kafka.journal.eventual.cassandra

import cats.Id
import com.datastax.oss.driver.api.core.ConsistencyLevel
import com.datastax.oss.driver.api.core.cql.{BoundStatement, PreparedStatement, Row, Statement}
import com.evolution.kafka.journal.cassandra.CassandraConsistencyConfig
import com.evolution.scassandra
import com.evolution.scassandra.TableName
import com.evolutiongaming.sstream.Stream
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.time.Duration
import scala.reflect.ClassTag

class Pointer2StatementsSpec extends AnyFunSuite with Matchers {
  import Pointer2StatementsSpec.*

  test("SelectTopics has a timeout of its own") {
    val settings = List.newBuilder[(String, AnyRef)]
    val executed = List.newBuilder[Statement[?]]

    lazy val bound: BoundStatement = stub[BoundStatement] { (method, args) =>
      settings += method.getName -> args.head
      bound
    }
    val prepared = stub[PreparedStatement] { (_, _) => bound }

    implicit val session: CassandraSession[Id] = new CassandraSession[Id] {
      def prepare(query: String): PreparedStatement = prepared
      def execute(statement: Statement[?]): Stream[Id, Row] = {
        executed += statement
        Stream.empty[Id, Row]
      }
      def unsafe: scassandra.CassandraSession[Id] = sys.error("not expected")
    }

    val selectTopics = Pointer2Statements
      .SelectTopics
      .of[Id](TableName("journal", "pointer2"), CassandraConsistencyConfig.Read(ConsistencyLevel.LOCAL_QUORUM))

    selectTopics() shouldEqual Set.empty
    executed.result() shouldEqual List(bound)
    settings.result() shouldEqual List(
      "setConsistencyLevel" -> ConsistencyLevel.LOCAL_QUORUM,
      "setTimeout" -> Duration.ofMinutes(10),
    )
  }
}

object Pointer2StatementsSpec {

  private def stub[A](
    f: (Method, List[AnyRef]) => AnyRef,
  )(implicit
    tag: ClassTag[A],
  ): A = {
    val handler = new InvocationHandler {
      def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        method.getName match {
          case "equals" => Boolean.box(proxy eq args.head)
          case "hashCode" => Int.box(System.identityHashCode(proxy))
          case "toString" => tag.runtimeClass.getSimpleName
          case _ => f(method, Option(args).toList.flatten)
        }
      }
    }
    Proxy.newProxyInstance(getClass.getClassLoader, Array(tag.runtimeClass), handler).asInstanceOf[A]
  }
}
