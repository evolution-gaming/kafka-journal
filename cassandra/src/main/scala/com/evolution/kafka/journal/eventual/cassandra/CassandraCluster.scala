package com.evolution.kafka.journal.eventual.cassandra

import cats.Parallel
import cats.effect.{Async, Resource}
import cats.syntax.all.*
import com.datastax.oss.driver.api.core.{CqlSession, CqlSessionBuilder}
import com.evolution.scassandra
import com.evolution.scassandra.{CassandraConfig, NextHostRetryPolicy}
import com.typesafe.config.ConfigValueFactory

/**
 * Provides access to a Cassandra cluster.
 *
 * A single underlying session is shared by all the sessions created by this instance.
 */
trait CassandraCluster[F[_]] {

  def session: Resource[F, CassandraSession[F]]

  def metadata: F[CassandraMetadata[F]]
}

object CassandraCluster {

  def apply[F[_]](
    implicit
    F: CassandraCluster[F],
  ): CassandraCluster[F] = F

  /**
   * Creates a cluster backed by the given session, the session is not closed by the cluster.
   */
  def apply[F[_]: Async: Parallel](
    underlying: scassandra.CassandraSession[F],
  ): CassandraCluster[F] = new CassandraCluster[F] {

    def session: Resource[F, CassandraSession[F]] = {
      CassandraSession.make[F](underlying).map { session => CassandraSession(session, trace = false) }
    }

    def metadata: F[CassandraMetadata[F]] = {
      Async[F].pure(CassandraMetadata[F](underlying))
    }
  }

  /**
   * Creates a cluster with the given configuration.
   *
   * Only the configuration is customizable here. To register request trackers, metrics, listeners
   * or codecs use the overload with the session builder, or create the session yourself and use
   * [[apply]].
   *
   * Fails if the configuration is in the format of scassandra for the Java driver 3, i.e. has
   * `contact-points` at the top level, as the Java driver 4 ignores such keys.
   *
   * @param retries
   *   max number of retries of a request, configures [[LoggingNextHostRetryPolicy]], which is
   *   [[NextHostRetryPolicy]] logging its decisions, as the retry policy of the default execution
   *   profile, overriding `advanced.retry-policy` of `config`
   */
  def make[F[_]: Async: Parallel](
    config: CassandraConfig,
    retries: Int,
  ): Resource[F, CassandraCluster[F]] = {
    for {
      builder <- Resource.eval(Async[F].delay { CqlSession.builder() })
      cluster <- make(config, retries, builder)
    } yield cluster
  }

  /**
   * Same as the overload above, with the session created by the given builder.
   *
   * Use it to register request trackers, metrics, listeners or codecs, as the Java driver 4 does
   * not allow to register these after the session is created.
   *
   * @param builder
   *   builder to create the session with, its configuration loader is replaced with the one of
   *   `config` and `retries`; the builder is mutable, do not share it between the clusters
   */
  def make[F[_]: Async: Parallel](
    config: CassandraConfig,
    retries: Int,
    builder: CqlSessionBuilder,
  ): Resource[F, CassandraCluster[F]] = {
    val configured = for {
      _ <- LegacyClientConfig
        .validate(config)
        .traverse_ { error => new IllegalArgumentException(error).raiseError[F, Unit] }
      builder <- Async[F].delay { builder.withConfigLoader(withRetries(config, retries).configLoader) }
    } yield builder
    for {
      builder <- Resource.eval(configured)
      session <- scassandra.CassandraSession.make[F](builder)
    } yield {
      apply[F](session)
    }
  }

  private[cassandra] def withRetries(config: CassandraConfig, retries: Int): CassandraConfig = {
    val driver = config
      .driver
      .withValue(
        "advanced.retry-policy.class",
        ConfigValueFactory.fromAnyRef(classOf[LoggingNextHostRetryPolicy].getName),
      )
      .withValue(NextHostRetryPolicy.MaxRetries.getPath, ConfigValueFactory.fromAnyRef(retries))
    CassandraConfig(driver)
  }
}
