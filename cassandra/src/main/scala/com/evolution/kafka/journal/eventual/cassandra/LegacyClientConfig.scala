package com.evolution.kafka.journal.eventual.cassandra

import com.evolution.scassandra.CassandraConfig

/**
 * Detects a Cassandra client configuration left in the format of scassandra for the Java driver 3.
 *
 * The configuration of the Java driver 4 has no such keys and ignores them silently, which results
 * in a session connecting to a wrong cluster or using unexpected settings.
 */
private[journal] object LegacyClientConfig {

  /**
   * Top level keys of the configuration of scassandra for the Java driver 3, none of these is a
   * key of the configuration of the Java driver 4, which has `basic`, `advanced` and `profiles`
   */
  val Keys: List[String] = List(
    "name",
    "port",
    "contact-points",
    "protocol-version",
    "pooling",
    "query",
    "reconnection",
    "socket",
    "authentication",
    "load-balancing",
    "speculative-execution",
    "compression",
    "log-queries",
    "jmx-reporting",
    "cloud-secure-connect-bundle",
    "metrics",
  )

  /**
   * @return
   *   an error message, if the configuration has the keys of scassandra for the Java driver 3
   */
  def validate(config: CassandraConfig): Option[String] = {
    val root = config.driver.root
    val keys = Keys.filter { key => root.containsKey(key) }
    if (keys.isEmpty) None
    else
      Some(
        s"Cassandra client configuration has the keys of the Java driver 3 format: ${ keys.mkString(", ") }. " +
          "These are ignored by the Java driver 4, move them to its format, i.e. `basic.contact-points`, see " +
          "https://github.com/evolution-gaming/scassandra/blob/master/docs/legacy-config-translation.md",
      )
  }
}
