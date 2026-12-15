package com.evolution.kafka.journal.eventual.cassandra

import com.evolution.kafka.journal.cassandra.CassandraConsistencyConfig
import com.evolution.scassandra.CassandraConfig
import com.typesafe.config.{Config, ConfigFactory}
import pureconfig.ConfigReader
import pureconfig.error.UserValidationFailed
import pureconfig.generic.semiauto.deriveReader

/**
 * Cassandra-specific configuration used by a plugin.
 *
 * Specifies long time storage configuration and Cassandra client parameters.
 *
 * @param retries
 *   Number of retries in [[com.evolution.scassandra.NextHostRetryPolicy]]. It will retry doing a
 *   request on the same host if it timed out, or switch to another host if error happened, or the
 *   host was not available on a first attempt.
 * @param segmentSize
 *   Number of records per one segment. The larger the number, the better the chance the recovery
 *   will hit the same partition, and be faster, but too large numbers are also will make larger
 *   Cassandra partitions with all the associated issues. See [[SegmentSize]] for more details.
 * @param client
 *   Cassandra client configuration, i.e. the configuration of the Java driver 4 in the format of
 *   its `datastax-java-driver` section, see [[CassandraConfig]] for more details. The defaults of
 *   the driver are used for the missing options, but not [[EventualCassandraConfig.DefaultClient]],
 *   which is used only if `client` is not configured at all. The same defaults are set in
 *   `reference.conf` of the journal plugin and of the replicator, where these are merged with the
 *   configured options. A configuration in the format of scassandra for the Java driver 3, i.e.
 *   with `contact-points` at the top level, is rejected.
 * @param schema
 *   Schema of Cassandra database, i.e. keyspace, names of the tables etc. It also contains a flag
 *   if schema should be automatically created if not present, which is useful for integration
 *   testing purposes etc.
 * @param consistencyConfig
 *   Consistency levels to use for read and for write statements to Cassandra. The main reason one
 *   may be interested to change it, is for integration tests with small number of Cassandra nodes.
 */
final case class EventualCassandraConfig(
  retries: Int = 100,
  segmentSize: SegmentSize = SegmentSize.default,
  client: CassandraConfig = EventualCassandraConfig.DefaultClient,
  schema: SchemaConfig = SchemaConfig.default,
  consistencyConfig: CassandraConsistencyConfig = CassandraConsistencyConfig.default,
)

object EventualCassandraConfig {

  /**
   * The options, which keep the defaults used with the Java driver 3, common for the journal and
   * for the replicator:
   *   - `LOCAL_QUORUM` consistency and idempotent statements;
   *   - request timeout of 12 seconds, which, unlike the read timeout of the Java driver 3, limits
   *     the whole request including its retries;
   *   - up to 4 connections per node with 32768 concurrent requests each, while the pool of the
   *     Java driver 4 has a fixed size and allows 32767 requests at most;
   *   - no bound values in the log: the Java driver 4 logs a query, which got a server side
   *     warning, with its values by default.
   */
  private[journal] lazy val CommonClientDefaults: Config = ConfigFactory.parseString(
    """
      |basic.request.timeout = 12 seconds
      |basic.request.consistency = LOCAL_QUORUM
      |basic.request.default-idempotence = true
      |advanced.connection.pool.local.size = 4
      |advanced.connection.max-requests-per-connection = 32767
      |advanced.request-tracker.logs.show-values = false
      |""".stripMargin,
  )

  /**
   * The defaults of the journal, same as in its `reference.conf`: [[CommonClientDefaults]] and page
   * size of 1000 rows
   */
  lazy val DefaultClient: CassandraConfig = CassandraConfig(
    ConfigFactory
      .parseString(
        """
          |basic.session-name = "journal"
          |basic.request.page-size = 1000
          |""".stripMargin,
      )
      .withFallback(CommonClientDefaults),
  )

  val default: EventualCassandraConfig = EventualCassandraConfig()

  /**
   * Rejects the configuration in the format of scassandra for the Java driver 3, as its keys are
   * ignored by the Java driver 4
   */
  private implicit val configReaderClient: ConfigReader[CassandraConfig] = {
    CassandraConfig.configReaderCassandraConfig.emap { config =>
      LegacyClientConfig.validate(config).map { error => UserValidationFailed(error) }.toLeft(config)
    }
  }

  implicit val configReaderEventualCassandraConfig: ConfigReader[EventualCassandraConfig] = deriveReader
}
