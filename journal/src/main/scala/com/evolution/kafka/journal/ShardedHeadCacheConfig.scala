package com.evolution.kafka.journal

import com.evolutiongaming.skafka.Topic

import scala.concurrent.duration.*

/**
 * Configuration of [[ShardedHeadCache]], in addition to [[HeadCacheConfig]].
 *
 * @param applicationId
 *   Identifies the application whose pods share the cache. Pods of different applications have
 *   independent caches even for the same topic.
 * @param eagerTopics
 *   Topics to start consuming when the cache is created. Other topics start on the first
 *   [[HeadCache#get]] for them.
 * @param partitionInitTimeout
 *   The timeout of initializing an assigned partition: creating its cache, reading the pointer from
 *   Cassandra and starting to serve it via [[HeadCacheTransport]]. This is called in a Kafka
 *   rebalance callback, so it must be bounded. If initialization times out, the consumer fails and
 *   is created again.
 */
final case class ShardedHeadCacheConfig(
  applicationId: String,
  eagerTopics: Set[Topic] = Set.empty,
  partitionInitTimeout: FiniteDuration = 10.seconds,
)

object ShardedHeadCacheConfig {

  /**
   * Consumer group id of a topic.
   */
  def groupId(applicationId: String, topic: Topic): String = s"$applicationId-headcache-$topic"
}
