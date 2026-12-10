package com.evolution.kafka.journal.eventual.cassandra

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import com.datastax.oss.driver.api.core.config.{DefaultDriverOption, DriverConfigLoader}
import com.datastax.oss.driver.api.core.{CqlSession, CqlSessionBuilder}
import com.evolution.kafka.journal.eventual.cassandra.CassandraClusterSpec.*
import com.evolution.scassandra.{CassandraConfig, NextHostRetryPolicy}
import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CompletableFuture, CompletionStage}
import scala.util.control.NoStackTrace

class CassandraClusterSpec extends AnyFunSuite with Matchers {

  test("withRetries configures the logging retry policy for all the profiles") {
    val config = CassandraConfig(ConfigFactory.parseString("profiles.slow.basic.request.timeout = 1 minute"))
    val driver = CassandraCluster.withRetries(config, retries = 7).configLoader.getInitialConfig
    for {
      profile <- List(driver.getDefaultProfile, driver.getProfile("slow"))
    } {
      profile.getString(DefaultDriverOption.RETRY_POLICY_CLASS) shouldEqual
        "com.evolution.kafka.journal.eventual.cassandra.LoggingNextHostRetryPolicy"
      profile.getInt(NextHostRetryPolicy.MaxRetries) shouldEqual 7
    }
  }

  test("make fails on the configuration of the Java driver 3 format") {
    val config = CassandraConfig(ConfigFactory.parseString("""contact-points = ["127.0.0.1"]"""))
    val result = CassandraCluster.make[IO](config, retries = 1).use_.attempt.unsafeRunSync()
    result match {
      case Left(error: IllegalArgumentException) => error.getMessage should include("contact-points")
      case other => fail(s"unexpected $other")
    }
  }

  test("make sets the configuration to the given session builder and creates the session with it") {
    val error = new RuntimeException("buildAsync") with NoStackTrace
    val builder = new TestBuilder(error)
    val config = CassandraConfig(ConfigFactory.parseString("basic.session-name = test"))
    val result = CassandraCluster.make[IO](config, retries = 7, builder).use_.attempt.unsafeRunSync()
    result shouldEqual Left(error)
    val profile = builder.loader.map { _.getInitialConfig.getDefaultProfile }
    profile.map { _.getString(DefaultDriverOption.SESSION_NAME) } shouldEqual Some("test")
    profile.map { _.getString(DefaultDriverOption.RETRY_POLICY_CLASS) } shouldEqual
      Some(classOf[LoggingNextHostRetryPolicy].getName)
    profile.map { _.getInt(NextHostRetryPolicy.MaxRetries) } shouldEqual Some(7)
  }

  test("make does not use the session builder with the configuration of the Java driver 3 format") {
    val builder = new TestBuilder(new RuntimeException("buildAsync") with NoStackTrace)
    val config = CassandraConfig(ConfigFactory.parseString("""contact-points = ["127.0.0.1"]"""))
    val result = CassandraCluster.make[IO](config, retries = 1, builder).use_.attempt.unsafeRunSync()
    result.left.map { _.getClass } shouldEqual Left(classOf[IllegalArgumentException])
    builder.loader shouldEqual None
  }
}

object CassandraClusterSpec {

  final class TestBuilder(error: Throwable) extends CqlSessionBuilder {

    private val loaderRef = new AtomicReference(Option.empty[DriverConfigLoader])

    def loader: Option[DriverConfigLoader] = loaderRef.get()

    override def withConfigLoader(configLoader: DriverConfigLoader): CqlSessionBuilder = {
      loaderRef.set(Option(configLoader))
      super.withConfigLoader(configLoader)
    }

    override def buildAsync(): CompletionStage[CqlSession] = CompletableFuture.failedFuture(error)
  }
}
