package com.evolution.kafka.journal.eventual.cassandra

import com.datastax.oss.driver.api.core.ConsistencyLevel
import com.datastax.oss.driver.api.core.context.DriverContext
import com.datastax.oss.driver.api.core.retry.{RetryDecision, RetryPolicy}
import com.datastax.oss.driver.api.core.servererrors.{CoordinatorException, WriteType}
import com.datastax.oss.driver.api.core.session.Request
import com.evolution.scassandra.NextHostRetryPolicy
import org.slf4j.LoggerFactory

/**
 * [[NextHostRetryPolicy]] logging its decisions to retry a request, as `LoggingRetryPolicy` of the
 * Java driver 3 did.
 *
 * Neither the statement nor its values are logged.
 *
 * The driver creates the policy from the configuration, see [[CassandraCluster.make]].
 */
final class LoggingNextHostRetryPolicy private[cassandra] (
  policy: RetryPolicy,
  log: String => Unit,
) extends RetryPolicy {

  def this(context: DriverContext, profileName: String) = {
    this(
      new NextHostRetryPolicy(context, profileName),
      LoggingNextHostRetryPolicy.logOf(context.getSessionName, profileName),
    )
  }

  override def onReadTimeout(
    request: Request,
    consistencyLevel: ConsistencyLevel,
    blockFor: Int,
    received: Int,
    dataPresent: Boolean,
    retryCount: Int,
  ): RetryDecision = {
    val decision = policy
      .onReadTimeoutVerdict(request, consistencyLevel, blockFor, received, dataPresent, retryCount)
      .getRetryDecision
    logged(decision) {
      s"read timeout (consistency: $consistencyLevel, required responses: $blockFor, " +
        s"received responses: $received, data retrieved: $dataPresent, retries: $retryCount)"
    }
  }

  override def onWriteTimeout(
    request: Request,
    consistencyLevel: ConsistencyLevel,
    writeType: WriteType,
    blockFor: Int,
    received: Int,
    retryCount: Int,
  ): RetryDecision = {
    val decision = policy
      .onWriteTimeoutVerdict(request, consistencyLevel, writeType, blockFor, received, retryCount)
      .getRetryDecision
    logged(decision) {
      s"write timeout (consistency: $consistencyLevel, write type: $writeType, " +
        s"required acknowledgments: $blockFor, received acknowledgments: $received, retries: $retryCount)"
    }
  }

  override def onUnavailable(
    request: Request,
    consistencyLevel: ConsistencyLevel,
    required: Int,
    alive: Int,
    retryCount: Int,
  ): RetryDecision = {
    val decision = policy
      .onUnavailableVerdict(request, consistencyLevel, required, alive, retryCount)
      .getRetryDecision
    logged(decision) {
      s"unavailable exception (consistency: $consistencyLevel, required replica: $required, " +
        s"alive replica: $alive, retries: $retryCount)"
    }
  }

  override def onRequestAborted(request: Request, error: Throwable, retryCount: Int): RetryDecision = {
    val decision = policy.onRequestAbortedVerdict(request, error, retryCount).getRetryDecision
    logged(decision) { s"aborted request (retries: $retryCount, error: $error)" }
  }

  override def onErrorResponse(request: Request, error: CoordinatorException, retryCount: Int): RetryDecision = {
    val decision = policy.onErrorResponseVerdict(request, error, retryCount).getRetryDecision
    logged(decision) { s"error response (retries: $retryCount, error: $error)" }
  }

  override def close(): Unit = policy.close()

  private def logged(decision: RetryDecision)(reason: => String): RetryDecision = {
    decision match {
      case RetryDecision.RETRY_SAME => log(s"Retrying on the same host on $reason")
      case RetryDecision.RETRY_NEXT => log(s"Retrying on the next host on $reason")
      case RetryDecision.IGNORE => log(s"Ignoring $reason")
      case _ => ()
    }
    decision
  }
}

private[cassandra] object LoggingNextHostRetryPolicy {

  private def logOf(sessionName: String, profileName: String): String => Unit = {
    val logger = LoggerFactory.getLogger(classOf[LoggingNextHostRetryPolicy])
    val prefix = s"[$sessionName|$profileName]"
    message => logger.info(s"$prefix $message")
  }
}
