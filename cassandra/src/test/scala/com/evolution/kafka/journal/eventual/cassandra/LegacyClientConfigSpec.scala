package com.evolution.kafka.journal.eventual.cassandra

import com.evolution.scassandra.CassandraConfig
import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class LegacyClientConfigSpec extends AnyFunSuite with Matchers {

  private def validate(config: String) = LegacyClientConfig.validate(CassandraConfig(ConfigFactory.parseString(config)))

  test("accept the configuration of the Java driver 4") {
    validate(
      """
        |basic {
        |  contact-points = ["127.0.0.1:9042"]
        |  load-balancing-policy.local-datacenter = "datacenter1"
        |  request.consistency = LOCAL_QUORUM
        |}
        |advanced.reconnection-policy.base-delay = 300ms
        |profiles.slow.basic.request.timeout = 1 minute
        |""".stripMargin,
    ) shouldEqual None
  }

  test("accept an empty configuration") {
    validate("") shouldEqual None
  }

  test("reject the configuration of the Java driver 3 format") {
    val error = validate(
      """
        |name = "journal"
        |contact-points = ["127.0.0.1"]
        |query.consistency = "LOCAL_QUORUM"
        |authentication {
        |  username = "username"
        |  password = "password"
        |}
        |""".stripMargin,
    )
    error.map { _.takeWhile(_ != '.') } shouldEqual Some(
      "Cassandra client configuration has the keys of the Java driver 3 format: " +
        "name, contact-points, query, authentication",
    )
    error.exists { _.contains("password\"") } shouldEqual false
  }

  test("reject a partially migrated configuration") {
    val error = validate(
      """
        |basic.contact-points = ["127.0.0.1:9042"]
        |socket.read-timeout = 30s
        |""".stripMargin,
    )
    error.exists { _.contains("format: socket.") } shouldEqual true
  }
}
