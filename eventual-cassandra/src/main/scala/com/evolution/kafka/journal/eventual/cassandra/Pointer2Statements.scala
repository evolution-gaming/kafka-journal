package com.evolution.kafka.journal.eventual.cassandra

import cats.Monad
import cats.syntax.all.*
import com.datastax.oss.driver.api.core.data.GettableByName
import com.evolution.kafka.journal.cassandra.CassandraConsistencyConfig
import com.evolution.kafka.journal.cassandra.SkafkaHelperExtension.*
import com.evolution.kafka.journal.eventual.cassandra.CassandraHelper.*
import com.evolution.scassandra.syntax.*
import com.evolution.scassandra.{DecodeRow, TableName}
import com.evolutiongaming.catshelper.DataHelper.*
import com.evolutiongaming.skafka.{Offset, Partition, Topic}

import java.time.Instant
import scala.collection.immutable.SortedSet
import scala.concurrent.duration.*
import scala.jdk.DurationConverters.*

private[journal] object Pointer2Statements {

  def createTable(name: TableName): String = {
    s"""
       |CREATE TABLE IF NOT EXISTS ${ name.toCql } (
       |topic text,
       |partition int,
       |offset bigint,
       |created timestamp,
       |updated timestamp,
       |PRIMARY KEY ((topic, partition)))
       |""".stripMargin
  }

  trait SelectTopics[F[_]] {
    def apply(): F[SortedSet[Topic]]
  }

  object SelectTopics {

    /**
     * The query scans the whole table and may take longer than `basic.request.timeout`, which
     * limits a request including its retries, hence the timeout of its own.
     */
    val Timeout: FiniteDuration = 10.minutes

    def of[F[_]: Monad: CassandraSession](
      name: TableName,
      consistencyConfig: CassandraConsistencyConfig.Read,
    ): F[SelectTopics[F]] = {

      val query = s"""SELECT DISTINCT topic, partition FROM ${ name.toCql }""".stripMargin

      query
        .prepare
        .map { prepared =>
          new SelectTopics[F] {

            def apply(): F[SortedSet[Topic]] = {
              prepared
                .bind()
                .setConsistencyLevel(consistencyConfig.value)
                .setTimeout(Timeout.toJava)
                .execute
                .toList
                .map { records =>
                  records.map { _.decode[Topic]("topic") }.toSortedSet
                }
            }
          }
        }
    }
  }

  trait Select[F[_]] {

    def apply(topic: Topic, partition: Partition): F[Option[Select.Result]]
  }

  object Select {

    final case class Result(created: Option[Instant])

    object Result {
      implicit val decodeResult: DecodeRow[Result] = new DecodeRow[Result] {
        def apply(row: GettableByName): Result = {
          Result(row.decode[Option[Instant]]("created"))
        }
      }
    }

    def of[F[_]: Monad: CassandraSession](
      name: TableName,
      consistencyConfig: CassandraConsistencyConfig.Read,
    ): F[Select[F]] = {
      s"""
         |SELECT created FROM ${ name.toCql }
         |WHERE topic = ?
         |AND partition = ?
         |"""
        .stripMargin
        .prepare
        .map { prepared =>
          new Select[F] {

            def apply(topic: Topic, partition: Partition): F[Option[Select.Result]] = {
              prepared
                .bind()
                .encode("topic", topic)
                .encode("partition", partition)
                .setConsistencyLevel(consistencyConfig.value)
                .first
                .map { _.map { _.decode[Result] } }
            }
          }
        }
    }
  }

  trait SelectOffset[F[_]] {

    def apply(topic: Topic, partition: Partition): F[Option[Offset]]
  }

  object SelectOffset {

    def of[F[_]: Monad: CassandraSession](
      name: TableName,
      consistencyConfig: CassandraConsistencyConfig.Read,
    ): F[SelectOffset[F]] = {

      val query =
        s"""
           |SELECT offset FROM ${ name.toCql }
           |WHERE topic = ?
           |AND partition = ?
           |""".stripMargin

      query
        .prepare
        .map { prepared =>
          new SelectOffset[F] {

            def apply(topic: Topic, partition: Partition): F[Option[Offset]] = {
              prepared
                .bind()
                .encode("topic", topic)
                .encode("partition", partition)
                .setConsistencyLevel(consistencyConfig.value)
                .first
                .map { _.map { _.decode[Offset]("offset") } }
            }
          }
        }
    }
  }

  trait Insert[F[_]] {

    def apply(
      topic: Topic,
      partition: Partition,
      offset: Offset,
      created: Instant,
      updated: Instant,
    ): F[Unit]
  }

  object Insert {

    def of[F[_]: Monad: CassandraSession](
      name: TableName,
      consistencyConfig: CassandraConsistencyConfig.Write,
    ): F[Insert[F]] = {

      val query =
        s"""
           |INSERT INTO ${ name.toCql } (topic, partition, offset, created, updated)
           |VALUES (?, ?, ?, ?, ?)
           |""".stripMargin

      query
        .prepare
        .map { prepared =>
          new Insert[F] {

            def apply(
              topic: Topic,
              partition: Partition,
              offset: Offset,
              created: Instant,
              updated: Instant,
            ): F[Unit] = {
              prepared
                .bind()
                .encode("topic", topic)
                .encode(partition)
                .encode(offset)
                .encode("created", created)
                .encode("updated", updated)
                .setConsistencyLevel(consistencyConfig.value)
                .first
                .void
            }
          }
        }
    }
  }

  trait Update[F[_]] {

    def apply(
      topic: Topic,
      partition: Partition,
      offset: Offset,
      timestamp: Instant,
    ): F[Unit]
  }

  object Update {

    def of[F[_]: Monad: CassandraSession](
      name: TableName,
      consistencyConfig: CassandraConsistencyConfig.Write,
    ): F[Update[F]] = {

      val query =
        s"""
           |UPDATE ${ name.toCql }
           |SET offset = ?, updated = ?
           |WHERE topic = ?
           |AND partition = ?
           |""".stripMargin

      query
        .prepare
        .map { prepared =>
          new Update[F] {

            def apply(
              topic: Topic,
              partition: Partition,
              offset: Offset,
              timestamp: Instant,
            ): F[Unit] = {
              prepared
                .bind()
                .encode("topic", topic)
                .encode("partition", partition)
                .encode("offset", offset)
                .encode("updated", timestamp)
                .setConsistencyLevel(consistencyConfig.value)
                .first
                .void
            }
          }
        }
    }
  }
}
