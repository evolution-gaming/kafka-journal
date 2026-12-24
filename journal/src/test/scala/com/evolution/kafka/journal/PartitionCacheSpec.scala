package com.evolution.kafka.journal

import cats.data.NonEmptyVector
import cats.effect.IO
import cats.syntax.all.*
import com.evolution.kafka.journal.IOSuite.*
import com.evolution.kafka.journal.PartitionCache.*
import com.evolution.kafka.journal.util.SkafkaHelper.*
import com.evolutiongaming.skafka.Offset
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import java.time.Instant
import scala.concurrent.TimeoutException
import scala.concurrent.duration.*
import scala.util.Try

class PartitionCacheSpec extends AsyncFunSuite with Matchers {
  import PartitionCacheSpec.*

  private def partitionCacheOf(
    maxSize: Int = 10,
    dropUponLimit: Double = 0.1,
    timeout: FiniteDuration = 1.minute,
  ) = {
    PartitionCache.make[IO](maxSize, dropUponLimit, timeout)
  }

  private def dropTwoJournals(cache: PartitionCache[IO]): IO[Unit] = {
    for {
      _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
      _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
      _ <- cache.add(Record(id2, offset2, actionHeaderOf(seqNr0)))
    } yield {}
  }

  test("get Result.empty when cache is empty") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case _: Result.Later.Empty[IO] => () }
        } yield a
      }
      .run()
  }

  test("get Result.ahead when offset equals request") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.remove(offset0)
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.ahead when offset is greater than request") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.remove(offset1)
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.empty when offset is smaller than request") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.remove(offset0)
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case _: Result.Later.Empty[IO] => () }
        } yield a
      }
      .run()
  }

  test("get HeadInfo.empty") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get HeadInfo.empty if no entries") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.remove(offset0)
          _ <- IO { a shouldEqual none }
          a <- cache.add(Record(offset1, none))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield a
      }
      .run()
  }

  test("get HeadInfo.append") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset1, actionHeaderOf(seqNr0)))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset1, seqNr0, none)) }
        } yield {}
      }
      .run()
  }

  test("get HeadInfo.delete") {
    partitionCacheOf()
      .use { cache =>
        val actionHeader = ActionHeader.Delete(to = DeleteTo(seqNr0), origin = none, version = none)
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.value(HeadInfo.delete(DeleteTo(seqNr0))) }
        } yield {}
      }
      .run()
  }

  test("delete beyond the last seqNr, then append from the beginning in separate polls") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, Offset.unsafe(0), deleteHeaderOf(100)))
          _ <- cache.add(Record(id0, Offset.unsafe(1), actionHeaderOf(SeqNr.min)))
          a <- cache.get(id0, Offset.unsafe(1))
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(Offset.unsafe(1), SeqNr.min, none)) }
        } yield {}
      }
      .run()
  }

  test("delete beyond the last seqNr, then append in separate polls keeps the valid part of the delete") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, Offset.unsafe(0), deleteHeaderOf(100)))
          _ <- cache.add(Record(id0, Offset.unsafe(1), actionHeaderOf(SeqNr.unsafe(6))))
          a <- cache.get(id0, Offset.unsafe(1))
          _ <- IO {
            a shouldEqual
              Result.value(HeadInfo.append(Offset.unsafe(1), SeqNr.unsafe(6), SeqNr.unsafe(5).toDeleteTo.some))
          }
        } yield {}
      }
      .run()
  }

  test("purge, then stale delete in separate polls stays purged") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, Offset.unsafe(0), purgeHeader))
          _ <- cache.add(Record(id0, Offset.unsafe(1), deleteHeaderOf(1)))
          a <- cache.get(id0, Offset.unsafe(1))
          _ <- IO { a shouldEqual Result.value(HeadInfo.Purge) }
        } yield {}
      }
      .run()
  }

  test("append, then purge and append from the beginning in a single poll") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, Offset.unsafe(0), actionHeaderOf(SeqNr.unsafe(3))))
          _ <- cache.add(
            Record(id0, Offset.unsafe(1), purgeHeader),
            Record(id0, Offset.unsafe(2), actionHeaderOf(SeqNr.min)),
          )
          a <- cache.get(id0, Offset.unsafe(2))
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(Offset.unsafe(2), SeqNr.min, none)) }
        } yield {}
      }
      .run()
  }

  test("valid delete, then purge and append from the beginning in a single poll") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, Offset.unsafe(0), deleteHeaderOf(3)))
          _ <- cache.add(
            Record(id0, Offset.unsafe(1), purgeHeader),
            Record(id0, Offset.unsafe(2), actionHeaderOf(SeqNr.min)),
          )
          a <- cache.get(id0, Offset.unsafe(2))
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(Offset.unsafe(2), SeqNr.min, none)) }
        } yield {}
      }
      .run()
  }

  test("records already applied to an entry are ignored") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, Offset.unsafe(0), actionHeaderOf(SeqNr.min)))
          _ <- cache.add(Record(id0, Offset.unsafe(1), purgeHeader))
          // intentionally same as first addition
          _ <- cache.add(Record(id0, Offset.unsafe(0), actionHeaderOf(SeqNr.min)))
          a <- cache.get(id0, Offset.unsafe(1))
          _ <- IO { a shouldEqual Result.value(HeadInfo.Purge) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and add same offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          b <- cache.add(Record(id0, offset1, actionHeader))
          _ <- IO { b shouldEqual Diff(1).some }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and add same offset with different id") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          b <- cache.add(Record(id1, offset1, actionHeader))
          _ <- IO { b shouldEqual Diff(1).some }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and add greater offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          b <- cache.add(Record(id0, offset2, actionHeader))
          _ <- IO { b shouldEqual Diff(2).some }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and add greater offset with different id") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          b <- cache.add(Record(id1, offset2, actionHeader))
          _ <- IO { b shouldEqual Diff(2).some }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and add smaller offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset2)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          b <- cache.add(Record(id0, offset1, actionHeader))
          _ <- IO { b shouldEqual Diff(1).some }
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          b <- cache.add(Record(id0, offset2, actionHeader))
          _ <- IO { b shouldEqual Diff(1).some }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and add smaller offset with different id") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset2)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          b <- cache.add(Record(id1, offset1, actionHeader))
          _ <- IO { b shouldEqual Diff(1).some }
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          b <- cache.add(Record(id1, offset2, actionHeader))
          _ <- IO { b shouldEqual Diff(1).some }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add same offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          b <- cache.add(Record(id0, offset0, actionHeader))
          _ <- IO { b shouldEqual none }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add same offset with different id") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          b <- cache.add(Record(id1, offset0, actionHeader))
          _ <- IO { b shouldEqual none }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add greater offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          b <- cache.add(Record(id0, offset1, actionHeader))
          _ <- IO { b shouldEqual none }
          a <- a
          _ <- IO { a shouldEqual Result.limited }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add greater offset with different id") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          d <- cache.add(Record(id1, offset1, actionHeader))
          _ <- IO { d shouldEqual none }
          a <- a
          _ <- IO { a shouldEqual Result.limited }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add smaller offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          _ <- cache.add(Record(id0, offset0, actionHeader))
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          _ <- cache.add(Record(id0, offset1, actionHeader))
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add smaller offset with different id") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          _ <- cache.add(Record(id1, offset0, actionHeader))
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          _ <- cache.add(Record(id1, offset1, actionHeader))
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and add replicated offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.remove(offset0)
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          _ <- cache.add(Record(id0, offset0, actionHeader))
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          _ <- cache.add(Record(id0, offset1, actionHeader))
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and remove same offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          _ <- cache.remove(offset0)
          a <- a
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and remove greater offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          _ <- cache.remove(offset1)
          a <- a
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.empty and remove smaller offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          _ <- cache.remove(offset0)
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          _ <- cache.remove(offset1)
          a <- a
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and remove same offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeader))
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          _ <- cache.remove(offset1)
          a <- a
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and remove greater offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeader))
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          _ <- cache.remove(offset2)
          a <- a
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and remove smaller offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeader))
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          _ <- cache.remove(offset0)
          b <- a.timeout(10.millis).attempt
          _ <- IO { b should matchPattern { case Left(_: TimeoutException) => } }
          _ <- cache.remove(offset1)
          a <- a
          _ <- IO { a shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.limited") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          // the cache size = 1
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset0, seqNr0, none)) }
          a <- cache.add(Record(id0, offset1, actionHeaderOf(seqNr1)))
          // the cache size = 1
          _ <- IO { a shouldEqual Diff(1).some }
          a <- cache.get(id0, offset1)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset0, seqNr1, none)) }
          a <- cache.add(Record(id1, offset2, actionHeaderOf(seqNr0)))
          // the cache size = 2
          _ <- IO { a shouldEqual Diff(1).some }
          a <- cache.get(id1, offset2)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset2, seqNr0, none)) }

          // this overflows the cache
          a <- cache.add(Record(id2, offset3, actionHeaderOf(seqNr0)))
          // the cache size = 1, we drop id0 and id1
          _ <- IO { a shouldEqual Diff(1).some }
          a <- cache.get(id2, offset3)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset3, seqNr0, none)) }
          a <- cache.get(id0, offset2)
          _ <- IO { a shouldEqual Result.limited }
          a <- cache.get(id1, offset2)
          _ <- IO { a shouldEqual Result.limited }

          a <- cache.add(Record(id3, offset4, actionHeaderOf(seqNr0)))
          // the cache size = 2, stores id2 and id3
          _ <- IO { a shouldEqual Diff(1).some }
          a <- cache.get(id2, offset3)
          // id2 is fully known
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset3, seqNr0, none)) }
          a <- cache.get(id3, offset4)
          // id3 is not fully known, because its `droppedUpTo` is after the replicated offset
          _ <- IO { a shouldEqual Result.limited }

          // we confirm that the replication moved past `droppedUpTo` of id3, now it is fully known
          _ <- cache.remove(offset3)
          a <- cache.get(id3, offset4)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset4, seqNr0, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited when dropUponLimit = 1.0") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 1.0)
      .use { cache =>
        for {
          a <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- IO { a shouldEqual none }
          a <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          _ <- IO { a shouldEqual Diff(1).some }
          a <- cache.add(Record(id2, offset2, actionHeaderOf(seqNr0)))
          _ <- IO { a shouldEqual Diff(1).some }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.limited }
          a <- cache.get(id1, offset1)
          _ <- IO { a shouldEqual Result.limited }
          a <- cache.get(id2, offset2)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset2, seqNr0, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited after append of oversized batch") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          d <- cache.add(
            NonEmptyVector.of(
              Record(id0, offset0, actionHeaderOf(seqNr0)),
              Record(id1, offset1, actionHeaderOf(seqNr0)),
              Record(id2, offset2, actionHeaderOf(seqNr0)),
            ),
          )
          _ <- IO { d shouldEqual none }
          a <- a
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset0, seqNr0, none)) }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.limited }
          a <- cache.get(id1, offset0)
          _ <- IO { a shouldEqual Result.limited }
          a <- cache.get(id2, offset2)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset2, seqNr0, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited for dropped and unknown journals, Result.value for kept ones") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- dropTwoJournals(cache)
          result <- cache.get(id0, offset2)
          _ <- IO { result shouldEqual Result.limited }
          result <- cache.get(id2, offset2)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset2, seqNr0, none)) }
          result <- cache.get(id3, offset2)
          _ <- IO { result shouldEqual Result.limited }
        } yield {}
      }
      .run()
  }

  test("get Result.limited instead of Result.Later.Behind[IO] after journals are dropped") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- dropTwoJournals(cache)
          result <- cache.get(id0, offset3)
          _ <- IO { result shouldEqual Result.limited }
        } yield {}
      }
      .run()
  }

  test("get Result.limited for a journal added again after being dropped, until dropped records are replicated") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- dropTwoJournals(cache)
          _ <- cache.add(Record(id0, offset3, actionHeaderOf(seqNr1)))
          result <- cache.get(id0, offset3)
          _ <- IO { result shouldEqual Result.limited }
          result <- cache.get(id2, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset2, seqNr0, none)) }
          _ <- cache.remove(offset0)
          result <- cache.get(id0, offset3)
          _ <- IO { result shouldEqual Result.limited }
          _ <- cache.remove(offset1)
          result <- cache.get(id0, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset3, seqNr1, none)) }
          result <- cache.get(id1, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
          result <- cache.get(id2, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset2, seqNr0, none)) }
          result <- cache.get(id3, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited after two drops until the records dropped before a journal was added are replicated") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- dropTwoJournals(cache)
          _ <- cache.add(Record(id3, offset3, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id4, offset4, actionHeaderOf(seqNr0)))
          // id4 was added after the first drop, and survived the second one
          result <- cache.get(id4, offset4)
          _ <- IO { result shouldEqual Result.limited }
          _ <- cache.remove(offset1)
          result <- cache.get(id4, offset4)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset4, seqNr0, none)) }
          result <- cache.get(id2, offset4)
          _ <- IO { result shouldEqual Result.limited }
          result <- cache.get(id3, offset4)
          _ <- IO { result shouldEqual Result.limited }
          _ <- cache.remove(offset3)
          result <- cache.get(id4, offset4)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset4, seqNr0, none)) }
          result <- cache.get(id2, offset4)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
          result <- cache.get(id3, offset4)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited until the last record of a dropped journal is replicated") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset2, actionHeaderOf(seqNr1)))
          _ <- cache.add(Record(id2, offset3, actionHeaderOf(seqNr0)))
          _ <- cache.remove(offset1)
          result <- cache.get(id1, offset3)
          _ <- IO { result shouldEqual Result.limited }
          _ <- cache.remove(offset2)
          result <- cache.get(id1, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
          result <- cache.get(id2, offset3)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset3, seqNr0, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited until the dropped record with offset 0 is replicated") {
    partitionCacheOf(maxSize = 1)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          result <- cache.get(id0, offset1)
          _ <- IO { result shouldEqual Result.limited }
          _ <- cache.remove(offset0)
          result <- cache.get(id0, offset1)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
          result <- cache.get(id1, offset1)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset1, seqNr0, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.limited for a journal added again after being dropped when it gets a new record") {
    partitionCacheOf(maxSize = 1)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id0, offset2, actionHeaderOf(seqNr1)))
          _ <- cache.add(Record(id0, offset3, actionHeaderOf(seqNr2)))
          result <- cache.get(id0, offset3)
          _ <- IO { result shouldEqual Result.limited }
        } yield {}
      }
      .run()
  }

  test("get Result.value for a journal kept upon a drop when it gets a new record") {
    partitionCacheOf(maxSize = 1)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset2, actionHeaderOf(seqNr1)))
          result <- cache.get(id1, offset2)
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset1, seqNr1, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.value for a journal dropped after its records are replicated") {
    partitionCacheOf(maxSize = 1)
      .use { cache =>
        for {
          _ <- cache.remove(offset0)
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          result <- cache.get(id0, offset1)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO] and drop journals") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          result <- cache.get(id0, offset3)
          resultLater <- result.matchOrError { case behind: Result.Later.Behind[IO] => behind.value }
          _ <- cache.add(Record(id2, offset2, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id0, offset3, actionHeader))
          result <- resultLater
          _ <- IO { result shouldEqual Result.limited }
        } yield {}
      }
      .run()
  }

  test("get Result.Later.Behind[IO], drop journals and add after dropped records are replicated") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          result <- cache.get(id0, offset3)
          resultLater <- result.matchOrError { case behind: Result.Later.Behind[IO] => behind.value }
          _ <- cache.add(Record(id2, offset2, actionHeaderOf(seqNr0)))
          _ <- cache.remove(offset1)
          _ <- cache.add(Record(id0, offset3, actionHeaderOf(seqNr1)))
          result <- resultLater
          _ <- IO { result shouldEqual Result.value(HeadInfo.append(offset3, seqNr1, none)) }
        } yield {}
      }
      .run()
  }

  test("get Result.ahead for a replicated offset after journals are dropped") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          _ <- dropTwoJournals(cache)
          _ <- cache.remove(offset0)
          result <- cache.get(id0, offset0)
          _ <- IO { result shouldEqual Result.ahead }
        } yield {}
      }
      .run()
  }

  test("get Result.value for an offset before the last records of kept journals after dropped records are replicated") {
    partitionCacheOf(maxSize = 2)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset1, actionHeaderOf(seqNr0)))
          _ <- cache.add(Record(id1, offset2, actionHeaderOf(seqNr1)))
          _ <- cache.add(Record(id2, offset3, actionHeaderOf(seqNr0)))
          _ <- cache.remove(offset0)
          result <- cache.get(id0, offset1)
          _ <- IO { result shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("marks do not impact limits") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          a <- cache.add(
            NonEmptyVector.of(
              Record(id0, offset0, actionHeader),
              Record(id1, offset1, actionHeader),
              Record(id2, offset2, actionHeader),
            ),
          )
          _ <- IO { a shouldEqual none }
          a <- cache.get(id0, offset0)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
          a <- cache.get(id2, offset1)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
          a <- cache.get(id0, offset2)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("replicated records do not impact limits") {
    partitionCacheOf(maxSize = 2, dropUponLimit = 0.5)
      .use { cache =>
        for {
          // the consumer seeked to offset1, then the replicated offset advanced to offset2 before the first add
          _ <- cache.remove(offset0)
          _ <- cache.remove(offset2)
          _ <- cache.add(
            NonEmptyVector.of(
              Record(id1, offset1, actionHeaderOf(seqNr0)),
              Record(id2, offset2, actionHeaderOf(seqNr0)),
              Record(id3, offset3, actionHeaderOf(seqNr0)),
              Record(id4, offset4, actionHeaderOf(seqNr0)),
            ),
          )
          a <- cache.get(id3, offset4)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset3, seqNr0, none)) }
          a <- cache.get(id4, offset4)
          _ <- IO { a shouldEqual Result.value(HeadInfo.append(offset4, seqNr0, none)) }
          a <- cache.get(id1, offset4)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
          a <- cache.get(id2, offset4)
          _ <- IO { a shouldEqual Result.value(HeadInfo.empty) }
        } yield {}
      }
      .run()
  }

  test("offset") {
    partitionCacheOf()
      .use { cache =>
        for {
          a <- cache.offset
          _ <- IO { a shouldEqual none }
          a <- cache.remove(offset1)
          _ <- IO { a shouldEqual none }
          a <- cache.offset
          _ <- IO { a shouldEqual offset1.some }
          a <- cache.remove(offset0)
          _ <- IO { a shouldEqual none }
          a <- cache.offset
          _ <- IO { a shouldEqual offset1.some }
          a <- cache.add(Record(id0, offset2, actionHeader))
          _ <- IO { a shouldEqual none }
          a <- cache.offset
          _ <- IO { a shouldEqual offset2.some }
          a <- cache.remove(offset3)
          _ <- IO { a shouldEqual Diff(2).some }
          a <- cache.offset
          _ <- IO { a shouldEqual offset3.some }
        } yield {}
      }
      .run()
  }

  test("isEmpty") {
    partitionCacheOf(timeout = 10.millis)
      .use { cache =>
        for {
          a <- cache.isEmpty
          _ <- IO { a shouldEqual true }
          _ <- cache.remove(offset0)
          a <- cache.isEmpty
          _ <- IO { a shouldEqual true }
          _ <- cache.add(Record(id0, offset1, actionHeader))
          a <- cache.isEmpty
          _ <- IO { a shouldEqual false }
          _ <- cache.remove(offset1)
          a <- cache.isEmpty
          _ <- IO { a shouldEqual true }
          // a pending listener must be notified by `remove`, so the cache is not empty
          _ <- cache.get(id0, offset2)
          a <- cache.isEmpty
          _ <- IO { a shouldEqual false }
        } yield {}
      }
      .run()
  }

  test("isEmpty when the added record is already replicated") {
    partitionCacheOf()
      .use { cache =>
        for {
          _ <- cache.remove(offset0)
          _ <- cache.add(Record(id0, offset0, actionHeader))
          a <- cache.isEmpty
          _ <- IO { a shouldEqual true }
        } yield {}
      }
      .run()
  }

  test("timeout when empty") {
    partitionCacheOf(timeout = 10.millis)
      .use { cache =>
        for {
          a <- cache.get(id0, offset0)
          a <- a.matchOrError { case a: Result.Later.Empty[IO] => a.value }
          a <- a
          _ <- IO { a shouldEqual Result.Now.timeout(10.millis) }
        } yield {}
      }
      .run()

  }

  test("timeout when behind") {
    partitionCacheOf(timeout = 10.millis)
      .use { cache =>
        for {
          _ <- cache.add(Record(id0, offset0, actionHeader))
          a <- cache.get(id0, offset1)
          a <- a.matchOrError { case a: Result.Later.Behind[IO] => a.value }
          a <- a
          _ <- IO { a shouldEqual Result.Now.timeout(10.millis) }
        } yield {}
      }
      .run()
  }

  test("release") {
    val result = for {
      value <- partitionCacheOf().use { cache =>
        cache
          .get(id0, offset0)
          .map { result => (cache, result) }
      }
      (cache, a) = value
      a <- a.toNow.attempt
      _ <- IO { a shouldEqual ReleasedError.asLeft }
      a <- cache.get(id0, offset0).attempt
      _ <- IO { a shouldEqual ReleasedError.asLeft }
      a <- cache.add(Record(id0, offset0, actionHeader)).attempt
      _ <- IO { a shouldEqual ReleasedError.asLeft }
      a <- cache.remove(offset0).attempt
      _ <- IO { a shouldEqual ReleasedError.asLeft }
    } yield {}
    result.run()
  }
}

object PartitionCacheSpec {
  val timestamp: Instant = Instant.now()
  val offset0: Offset = Offset.min
  val offset1: Offset = offset0.inc[Try].get
  val offset2: Offset = offset1.inc[Try].get
  val offset3: Offset = offset2.inc[Try].get
  val offset4: Offset = offset3.inc[Try].get
  val id0: String = "id0"
  val id1: String = "id1"
  val id2: String = "id2"
  val id3: String = "id3"
  val id4: String = "id4"
  val seqNr0: SeqNr = SeqNr.min
  val seqNr1: SeqNr = seqNr0.next[Try].get
  val seqNr2: SeqNr = seqNr1.next[Try].get

  val actionHeader: ActionHeader = ActionHeader.Mark("mark", none, none)

  def actionHeaderOf(seqNr: SeqNr): ActionHeader.Append = {
    ActionHeader.Append(
      range = SeqRange(seqNr),
      origin = none,
      payloadType = PayloadType.Binary,
      metadata = HeaderMetadata.empty,
      version = none,
    )
  }

  def deleteHeaderOf(seqNr: Int): ActionHeader.Delete = {
    ActionHeader.Delete(to = SeqNr.unsafe(seqNr).toDeleteTo, origin = none, version = none)
  }

  val purgeHeader: ActionHeader.Purge = ActionHeader.Purge(origin = none, version = none)

  private implicit class Ops[A](val self: A) extends AnyVal {
    def matchOrError[B](pf: PartialFunction[A, B]): IO[B] = {
      pf.lift(self) match {
        case Some(a) =>
          a.pure[IO]
        case None =>
          new MatchError(self).raiseError[IO, B]
      }
    }
  }
}
