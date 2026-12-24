# Kafka Journal

[![Build Status](https://github.com/evolution-gaming/kafka-journal/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/evolution-gaming/kafka-journal/actions?query=workflow%3ACI+branch%3Amaster)
[![Coverage Status](https://coveralls.io/repos/github/evolution-gaming/kafka-journal/badge.svg?branch=master)](https://coveralls.io/github/evolution-gaming/kafka-journal?branch=master)
[![Codacy Badge](https://app.codacy.com/project/badge/Grade/a391e347e329454e8f992717113ec1ec)](https://app.codacy.com/gh/evolution-gaming/kafka-journal/dashboard?utm_source=gh&utm_medium=referral&utm_content=&utm_campaign=Badge_grade)
[![Version](https://img.shields.io/badge/version-click-blue)](https://evolution.jfrog.io/artifactory/api/search/latestVersion?g=com.evolution&a=kafka-journal_2.13&repos=public)
[![Chat](https://badges.gitter.im/Join%20Chat.svg)](https://gitter.im/evolution-gaming/kafka-journal)

> Stream data from two sources where one is eventually consistent and the other one loses its tail

This library provides the ability to use [Kafka](https://kafka.apache.org) as storage for events.
Kafka is a perfect fit in case you want to have streaming capabilities for your events.
However, kafka-journal also uses [Cassandra](http://cassandra.apache.org) to keep performance of data access at acceptable level 
and overcome Kafka's `retention policy`. 
Cassandra is a default choice, but you may use any other storage which satisfies the following interfaces:
* Read side, called within client library [EventualJournal](journal/src/main/scala/com/evolution/kafka/journal/eventual/EventualJournal.scala) 
* Write side, called from replicator app [ReplicatedJournal](journal/src/main/scala/com/evolution/kafka/journal/eventual/ReplicatedJournal.scala) 

## High level description

### Writing flow

1. Journal client publishes events to Kafka
2. Replicator app stores events in Cassandra

### Reading flow

1. Client publishes special marker `Mark` to Kafka, so we can make sure there are no more events to expect
2. Client reads events from Cassandra, however, at this point we are not yet sure that all events are replicated from 
   Kafka to Cassandra
3. Client reads events from Kafka using offset of last event found in Cassandra
4. We consider recovery finished when the marker `Mark` is read from Kafka

## Notes

* one Kafka topic may be used for many different entities
* not all events must be on Kafka, as long as they are stored in Cassandra
* there is no snapshot support yet
* `Replicator` is a separate application running concurrently with Journal clients
* it is relatively easy to replace Cassandra with some other relational database

## State recovery performance

Performance of reading events depends on finding the closest offset to the marker and on replication latency (time 
difference between the moment event has been published on Kafka and the moment when it becomes available from
Cassandra).

The same Kafka consumer may be shared for many simultaneous recoveries.

## Read & write capabilities

* Client is allowed to `read` + `write` Kafka and `read` Cassandra
* Replicator is allowed to `read` Kafka and `read` + `write` Cassandra

Hence, we recommend configuring access rights accordingly.

## Api

See [Journals](journal/src/main/scala/com/evolution/kafka/journal/Journals.scala) and 
[Journal](journal/src/main/scala/com/evolution/kafka/journal/Journal.scala)

## Troubleshooting

### Kafka exceptions in logs

Kafka client tends to log some exceptions at `error` level, however in reality those are harmless in case if operation
retried successfully. Retriable exceptions usually extend [RetriableException](https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/errors/RetriableException.java).

List of known "error" cases which may be ignored:
* Offset commit failed on partition .. at offset ..: The request timed out.
* Offset commit failed on partition .. at offset ..: The coordinator is loading and hence can't process requests.
* Offset commit failed on partition .. at offset ..: This is not the correct coordinator.
* Offset commit failed on partition .. at offset ..: This server does not host this topic-partition. 

### Journal forks in logs

Replicator logs a journal fork if `seqNr` of a replicated event does not increase. Usually it means that two instances
of the same entity were writing to the journal at the same time:

* `Data integrity violated: seqNr .. duplicated by a journal fork` - the same `seqNr` was written twice, the next
  recovery of the entity may fail with `Data integrity violated: seqNr .. duplicated in multiple records`.
* `Suspected journal fork: seqNr .. did not increase` - `seqNr` came out of order, it could be a fork, but could also be
  parallel appends from the same writer.

Both are counted by `replicated_journal_forks_total` metric with `kind` label set to `duplicate` or `regression`.

* `Journal fork detection failed` - the detection itself failed, so forks among the replicated events, if any, were not
  detected or not reported. The events are replicated as usual.

In addition, the `eventual_journal_data_integrity_violations_total` metric counts forks observed by the client while
reading the journal, per `topic`, with the `enforced` label telling whether the corresponding data integrity check is
enabled, and the `kind` label set to:
* `orphan` - journal's head has meta-record ID, but new record lacks meta marker
* `purged_meta` - record from (previous) reincarnation was detected
* `seqnr_duplicate` - multiple journal records share the `seqNr`

The client-side metric is just for indication, the actual fork is detected by the replicator, if enabled. Client might:
* detect fork (much) later, when it tries to recover - usually leads to the actor's inability to recover, and it requires 
  manual inspection of stored journal and its amendments (decision which tine to discard, how it affects downstream 
  users, etc) to unblock the actor's recovery
* not detect fork, if an actor managed to save snapshot after fork happened

## Akka persistence plugin

In order to use `kafka-journal` as [akka persistence plugin](https://doc.akka.io/libraries/akka-core/2.6/persistence-plugins.html)
 have to add following to `*.conf` file:
```hocon
akka.persistence.journal.plugin = "evolutiongaming.kafka-journal.persistence.journal"
```

Unfortunately akka persistence's `snapshot` plugin is not implemented yet.

## Pekko persistence plugin

In order to use `kafka-journal` as [pekko persistence plugin](https://pekko.apache.org/docs/pekko/1.0/persistence-plugins.html)
have to add following to `*.conf` file:
```hocon
pekko.persistence.journal.plugin = "evolutiongaming.kafka-journal.persistence.journal"
```

Unfortunately pekko persistence's `snapshot` plugin is not implemented yet.

## Setup

```scala
addSbtPlugin("com.evolution" % "sbt-artifactory-plugin" % "0.0.2")

libraryDependencies += "com.evolution" %% "kafka-journal" % "5.0.0"

// for akka persistence
//libraryDependencies += "com.evolution" %% "kafka-journal-akka-persistence" % "5.0.0"

// for pekko persistence
libraryDependencies += "com.evolution" %% "kafka-journal-pekko-persistence" % "5.0.0"

libraryDependencies += "com.evolution" %% "kafka-journal-replicator" % "5.0.0"

libraryDependencies += "com.evolution" %% "kafka-journal-eventual-cassandra" % "5.0.0"
```

## Migration guide from 11.x to 12.0.0

`12.0.0` moves from the Java driver 3 for Cassandra (`com.evolutiongaming:scassandra`) to the Java driver 4
(`com.evolution:scassandra-v4`). Both the configuration and the API have changed.

### Configuration

> [!WARNING]
> `cassandra.client` is now the configuration of the Java driver 4, in the format of its `datastax-java-driver`
> section. The Java driver 4 ignores the keys of the previous format, so kafka-journal fails on start if it finds
> them in `client`, rather than connecting with unexpected settings.

Before:
```hocon
evolutiongaming.kafka-journal.persistence.journal.cassandra.client {
  contact-points = ["host1", "host2"]
  load-balancing.local-dc = "dc1"
  authentication {
    username = "user"
    password = "password"
  }
  query.consistency = "LOCAL_QUORUM"
}
```

After:
```hocon
evolutiongaming.kafka-journal.persistence.journal.cassandra.client {
  basic {
    contact-points = ["host1:9042", "host2:9042"]
    load-balancing-policy.local-datacenter = "dc1"
    request.consistency = "LOCAL_QUORUM"
  }
  advanced.auth-provider {
    class = PlainTextAuthProvider
    username = "user"
    password = "password"
  }
}
```

The most common keys:

| Before | After |
|---|---|
| `name` | `basic.session-name` |
| `contact-points`, `port` | `basic.contact-points`, the port is a part of each contact point |
| `load-balancing.local-dc` | `basic.load-balancing-policy.local-datacenter`, required if the contact points are set |
| `query.consistency` | `basic.request.consistency` |
| `query.fetch-size` | `basic.request.page-size` |
| `query.default-idempotence` | `basic.request.default-idempotence` |
| `socket.read-timeout` | `basic.request.timeout`, see the warning below |
| `authentication` | `advanced.auth-provider` |
| `reconnection.min-delay`, `reconnection.max-delay` | `advanced.reconnection-policy.base-delay`, `advanced.reconnection-policy.max-delay` |
| `pooling.local.connections-per-host-max` | `advanced.connection.pool.local.size` |
| `pooling.local.max-requests-per-connection` | `advanced.connection.max-requests-per-connection` |

See [the translation of all the keys](https://github.com/evolution-gaming/scassandra/blob/master/docs/legacy-config-translation.md)
in scassandra and [the configuration reference](https://docs.datastax.com/en/developer/java-driver/4.17/manual/core/configuration/reference/)
of the Java driver 4. The other keys of `cassandra`, e.g. `retries`, are the same as before.

> [!WARNING]
> **The request timeout has a different meaning.** The read timeout of the Java driver 3, 12 seconds by default,
> limited a single attempt. `basic.request.timeout` of the Java driver 4 limits **the whole request including
> its retries**, and is **2 seconds** by default.
>
> kafka-journal sets it to 12 seconds in `reference.conf` of the persistence plugins and of the replicator, and
> in the defaults of `EventualCassandraConfig` and `ReplicatorConfig`. A `client` read from any other path is
> used as is, with the defaults of the Java driver 4 for the options it does not have: set
> `basic.request.timeout` there explicitly.
>
> The only statement with a timeout of its own is the one behind `ReplicatedJournal#topics`: it scans the whole
> `pointer2` table and has 10 minutes.

Other differences in the defaults:
* the connection pool has a fixed size now, 2 connections per node with 32767 concurrent requests each, while
  the Java driver 3 kept 1 to 4 connections. A request is not queued if all the connections of a node are busy,
  the next node is tried right away. As with the timeout, a `client` read from another path gets the defaults of
  the Java driver 4: a single connection per node with 1024 concurrent requests;
* the retry policy of the default profile is set by kafka-journal according to `cassandra.retries`,
  `advanced.retry-policy` of `client` is overwritten.

### Code

* Types of the Java driver are in `com.datastax.oss.driver.api.core` now, and types of scassandra are in
  `com.evolution.scassandra`.
* `CassandraClusterOf` is gone, kafka-journal creates the session itself. `CassandraCluster` is created with:
  * `CassandraCluster.make(config, retries)`, only the configuration is customizable;
  * `CassandraCluster.make(config, retries, builder)` with a `CqlSessionBuilder`, to register request trackers,
    metrics, listeners or codecs;
  * `CassandraCluster(session)` with a session created by the caller.
* `KafkaJournal.cassandraClusterOf` is replaced with `KafkaJournal.cassandraCluster(config)`:
  ```scala
  override def cassandraCluster(config: KafkaJournalConfig): Resource[IO, CassandraCluster[IO]] = {
    val builder = CqlSession.builder().addRequestTracker(tracker)
    CassandraCluster.make[IO](config.cassandra.client, config.cassandra.retries, builder)
  }
  ```
* `KafkaJournal.adapterOf`, `KafkaJournal.adapterOfWithJournals`, `JournalAdapter.makeWithJournals` and
  `EventualCassandra.make` take `CassandraCluster` rather than `CassandraClusterOf`, `Replicator.make` does not
  take it anymore.
* `CassandraSession.apply` has no `retries` parameter, `CassandraSession.execute` takes `Statement[?]`, and
  `FromGFuture` is not required anymore.

## Migration guide from 4.3.1 to 5.0.0

In `5.0.0` we adapted Evolution's new organization name and changed packages.
To migrate code from 4.3.1 to 5.0.0:
* change organization in `libraryDependencies` from `com.evolutiongaming` to `com.evolution`
* if used, update artefact names from `kafka-journal-persistence*` to
  `kafka-journal-akka-persistence*` or `kafka-journal-pekko-persistence*`
* change imports:
  * from `import com.evolutiongaming.kafka.journal` to `import com.evolution.kafka.journal`
  * from `import akka.persistence.kafka.journal` to `import com.evolution.kafka.journal.akka.persistence`
* tech-related extensions were moved from `core` to corresponding tech modules, thus extra imports are required, like:
  * `com.evolution.kafka.journal.akka.OriginExtension` or `com.evolution.kafka.journal.pekko.OriginExtension` 
  * all Cassandra `encode*` and `decode*` extensions were moved to `kafka-journal-cassandra` module

## Presentations

* Jan 2019 [Riga Scala Community](https://www.meetup.com/Riga-Scala-Community/events/257926307)
* Apr 2019 [Amsterdam.scala](https://www.meetup.com/amsterdam-scala/events/260005066/)

## Development

To run unit-test, have to have Docker environment **running** (Docker Desktop, Rancher Desktop etc.). Some tests expect
to have `/var/run/docker.sock` available. In the case of Rancher Desktop, one might need to amend local setup with:
```shell
sudo ln -s $HOME/.rd/docker.sock /var/run/docker.sock
```

Developer's [Must Read](Notes%20for%20Next%20Developer.md) 
