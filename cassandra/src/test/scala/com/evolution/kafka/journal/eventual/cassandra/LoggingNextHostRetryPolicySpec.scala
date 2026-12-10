package com.evolution.kafka.journal.eventual.cassandra

import com.datastax.oss.driver.api.core.cql.SimpleStatement
import com.datastax.oss.driver.api.core.retry.{RetryDecision, RetryPolicy}
import com.datastax.oss.driver.api.core.servererrors.{CoordinatorException, WriteType}
import com.datastax.oss.driver.api.core.session.Request
import com.datastax.oss.driver.api.core.{ConsistencyLevel, DriverTimeoutException}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

class LoggingNextHostRetryPolicySpec extends AnyFunSuite with Matchers {

  private val statement = SimpleStatement.newInstance("SELECT secret FROM table WHERE id = ?", "secret-id")

  private final class Fixture(decision: RetryDecision) {
    private val logsRef = new AtomicReference(List.empty[String])
    private val closedRef = new AtomicBoolean(false)

    def logs: List[String] = logsRef.get()
    def closed: Boolean = closedRef.get()

    val policy = new LoggingNextHostRetryPolicy(
      new RetryPolicy {
        def onReadTimeout(
          request: Request,
          consistencyLevel: ConsistencyLevel,
          blockFor: Int,
          received: Int,
          dataPresent: Boolean,
          retryCount: Int,
        ): RetryDecision = decision
        def onWriteTimeout(
          request: Request,
          consistencyLevel: ConsistencyLevel,
          writeType: WriteType,
          blockFor: Int,
          received: Int,
          retryCount: Int,
        ): RetryDecision = decision
        def onUnavailable(
          request: Request,
          consistencyLevel: ConsistencyLevel,
          required: Int,
          alive: Int,
          retryCount: Int,
        ): RetryDecision = decision
        def onRequestAborted(request: Request, error: Throwable, retryCount: Int): RetryDecision = decision
        def onErrorResponse(request: Request, error: CoordinatorException, retryCount: Int): RetryDecision = decision
        def close(): Unit = closedRef.set(true)
      },
      log => { val _ = logsRef.updateAndGet(logs => logs :+ log) },
    )
  }

  test("log the retries on the same host") {
    val fixture = new Fixture(RetryDecision.RETRY_SAME)
    import fixture.*
    policy.onReadTimeoutVerdict(statement, ConsistencyLevel.LOCAL_QUORUM, 2, 1, false, 3).getRetryDecision shouldEqual
      RetryDecision.RETRY_SAME
    policy
      .onWriteTimeoutVerdict(statement, ConsistencyLevel.LOCAL_QUORUM, WriteType.BATCH, 2, 1, 4)
      .getRetryDecision shouldEqual RetryDecision.RETRY_SAME
    logs shouldEqual List(
      "Retrying on the same host on read timeout (consistency: LOCAL_QUORUM, required responses: 2, " +
        "received responses: 1, data retrieved: false, retries: 3)",
      "Retrying on the same host on write timeout (consistency: LOCAL_QUORUM, write type: BATCH, " +
        "required acknowledgments: 2, received acknowledgments: 1, retries: 4)",
    )
  }

  test("log the retries on the next host") {
    val fixture = new Fixture(RetryDecision.RETRY_NEXT)
    import fixture.*
    policy.onUnavailableVerdict(statement, ConsistencyLevel.QUORUM, 2, 1, 0).getRetryDecision shouldEqual
      RetryDecision.RETRY_NEXT
    policy
      .onRequestAbortedVerdict(statement, new DriverTimeoutException("timed out"), 1)
      .getRetryDecision shouldEqual RetryDecision.RETRY_NEXT
    logs shouldEqual List(
      "Retrying on the next host on unavailable exception (consistency: QUORUM, required replica: 2, " +
        "alive replica: 1, retries: 0)",
      "Retrying on the next host on aborted request (retries: 1, " +
        "error: com.datastax.oss.driver.api.core.DriverTimeoutException: timed out)",
    )
  }

  test("not log the rethrown errors, the statements and their values") {
    val rethrow = new Fixture(RetryDecision.RETHROW)
    rethrow.policy.onReadTimeoutVerdict(statement, ConsistencyLevel.ONE, 1, 0, false, 100).getRetryDecision shouldEqual
      RetryDecision.RETHROW
    rethrow.logs shouldEqual List.empty

    val retry = new Fixture(RetryDecision.RETRY_SAME)
    retry.policy.onReadTimeoutVerdict(statement, ConsistencyLevel.ONE, 1, 0, false, 0)
    retry.logs.exists { log => log.contains("secret") } shouldEqual false
  }

  test("close the underlying policy") {
    val fixture = new Fixture(RetryDecision.RETHROW)
    fixture.policy.close()
    fixture.closed shouldEqual true
  }
}
