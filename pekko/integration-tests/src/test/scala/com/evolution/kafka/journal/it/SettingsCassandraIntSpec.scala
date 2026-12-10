package com.evolution.kafka.journal.it

import cats.effect.*
import cats.implicits.*
import com.datastax.oss.driver.api.core.config.DriverExecutionProfile
import com.datastax.oss.driver.api.core.metadata.Node
import com.datastax.oss.driver.api.core.session.Request
import com.datastax.oss.driver.api.core.tracker.RequestTracker
import com.datastax.oss.driver.api.core.{CqlSession, CqlSessionBuilder}
import com.evolution.kafka.journal.IOSuite.*
import com.evolution.kafka.journal.cassandra.{CassandraConsistencyConfig, SettingsCassandra}
import com.evolution.kafka.journal.eventual.cassandra.*
import com.evolution.kafka.journal.{Setting, Settings}
import org.scalatest.wordspec.AsyncWordSpec

import java.util.concurrent.atomic.AtomicLong

class SettingsCassandraIntSpec extends AsyncWordSpec with JournalSuite {
  import IntegrationTestInstances.*

  private def setupSchemaAndMakeSettings(implicit
    cassandraCluster: CassandraCluster[IO],
    cassandraSession: CassandraSession[IO],
  ): IO[Settings[IO]] = {
    for {
      schema <- SetupSchema[IO](config.eventualCassandra.schema, origin.some, CassandraConsistencyConfig.default)
      settings <- SettingsCassandra.of[IO](schema.setting, origin.some, CassandraConsistencyConfig.default)
    } yield settings
  }

  // counts the requests using a tracker registered with the session builder
  private val requests = new AtomicLong

  private def builder: IO[CqlSessionBuilder] = {
    IO.delay {
      CqlSession
        .builder()
        .addRequestTracker(new RequestTracker {
          override def onSuccess(
            request: Request,
            latencyNanos: Long,
            executionProfile: DriverExecutionProfile,
            node: Node,
            requestLogPrefix: String,
          ): Unit = {
            val _ = requests.incrementAndGet()
          }
          override def close(): Unit = {}
        })
    }
  }

  private def resources: ResourceIO[Settings[IO]] = {
    for {
      builder <- builder.toResource
      cassandraCluster <- CassandraCluster.make[IO](
        config.eventualCassandra.client,
        config.eventualCassandra.retries,
        builder,
      )
      cassandraSession <- cassandraCluster.session
      settings <- setupSchemaAndMakeSettings(cassandraCluster, cassandraSession).toResource
    } yield settings
  }

  private def testProgramIo: IO[Unit] = {
    for {
      timestamp <- Clock[IO].realTimeInstant
      result <- resources.use { settings =>
        val setting = Setting(key = "key", value = "value", timestamp = timestamp, origin = origin.some)

        def fix(setting: Setting) = {
          setting.copy(timestamp = timestamp)
        }
        val all = for {
          settings <- settings.all.toList
        } yield
          for {
            setting <- settings
            if setting.key =!= "schema-version"
          } yield {
            fix(setting)
          }

        def get(key: Setting.Key) = for {
          setting <- settings.get(key)
        } yield
          for {
            setting <- setting
          } yield {
            fix(setting)
          }

        def remove(key: Setting.Key) = {
          for {
            setting <- settings.remove(key)
          } yield
            for {
              setting <- setting
            } yield {
              fix(setting)
            }
        }

        for {
          a <- get(setting.key)
          _ = a shouldEqual None
          a <- all
          _ = a shouldEqual Nil
          a <- remove(setting.key)
          _ = a shouldEqual None

          a <- settings.set(setting.key, setting.value)
          _ = a shouldEqual None
          a <- get(setting.key)
          _ = a shouldEqual setting.some
          a <- all
          _ = a shouldEqual List(setting)

          a <- remove(setting.key)
          _ = a shouldEqual setting.some
          a <- get(setting.key)
          _ = a shouldEqual None
          a <- all
          _ = a shouldEqual Nil
          a <- remove(setting.key)
          _ = a shouldEqual None

          // clean up the database
          _ <- remove(setting.key)

          a <- IO.delay { requests.get() }
          _ = a should be > 0L
        } yield {}
      }
    } yield {
      result
    }
  }

  "SettingsCassandra" should {
    "set, get, all, remove" in {
      testProgramIo.run()
    }
  }

}
