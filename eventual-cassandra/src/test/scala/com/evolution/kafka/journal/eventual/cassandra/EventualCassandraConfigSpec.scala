package com.evolution.kafka.journal.eventual.cassandra

import cats.syntax.all.*
import com.datastax.oss.driver.api.core.ConsistencyLevel
import com.datastax.oss.driver.api.core.config.DefaultDriverOption
import com.evolution.kafka.journal.cassandra.CassandraConsistencyConfig
import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import pureconfig.ConfigSource

import java.time.Duration

class EventualCassandraConfigSpec extends AnyFunSuite with Matchers {

  test("apply from empty config") {
    val config = ConfigFactory.empty()
    val expected = EventualCassandraConfig.default
    ConfigSource.fromConfig(config).load[EventualCassandraConfig] shouldEqual expected.asRight
  }

  test("apply from config") {
    val config = ConfigFactory.parseURL(getClass.getResource("eventual-cassandra.conf"))
    val expected = EventualCassandraConfig(
      retries = 1,
      segmentSize = SegmentSize.min,
      consistencyConfig = CassandraConsistencyConfig
        .default
        .copy(
          read = CassandraConsistencyConfig.Read(ConsistencyLevel.QUORUM),
        ),
    )
    ConfigSource.fromConfig(config).load[EventualCassandraConfig] shouldEqual expected.asRight
  }

  test("default client keeps the defaults used with the Java driver 3") {
    val profile = EventualCassandraConfig.default.client.configLoader.getInitialConfig.getDefaultProfile
    profile.getString(DefaultDriverOption.SESSION_NAME) shouldEqual "journal"
    profile.getString(DefaultDriverOption.REQUEST_CONSISTENCY) shouldEqual "LOCAL_QUORUM"
    profile.getInt(DefaultDriverOption.REQUEST_PAGE_SIZE) shouldEqual 1000
    profile.getBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE) shouldEqual true
    profile.getDuration(DefaultDriverOption.REQUEST_TIMEOUT) shouldEqual Duration.ofSeconds(12)
    profile.getInt(DefaultDriverOption.CONNECTION_POOL_LOCAL_SIZE) shouldEqual 4
    profile.getInt(DefaultDriverOption.CONNECTION_MAX_REQUESTS) shouldEqual 32767
    profile.getBoolean(DefaultDriverOption.REQUEST_LOGGER_VALUES) shouldEqual false
  }

  test("apply from config with the client of the Java driver 4 format") {
    val config = ConfigFactory.parseString(
      """
        |client.basic {
        |  contact-points = ["127.0.0.1:9042"]
        |  load-balancing-policy.local-datacenter = "datacenter1"
        |}
        |""".stripMargin,
    )
    val result = ConfigSource.fromConfig(config).load[EventualCassandraConfig]
    result.map { _.client.driver } shouldEqual config.getConfig("client").asRight
  }

  test("fail on config with the client of the Java driver 3 format") {
    val config = ConfigFactory.parseString(
      """
        |client {
        |  contact-points = ["127.0.0.1"]
        |  query.consistency = "LOCAL_QUORUM"
        |}
        |""".stripMargin,
    )
    val result = ConfigSource.fromConfig(config).load[EventualCassandraConfig]
    result.left.map { _.prettyPrint() }.left.exists { error =>
      error.contains("keys of the Java driver 3 format: contact-points, query") && error.contains("client")
    } shouldEqual true
  }
}
