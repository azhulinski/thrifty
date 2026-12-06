package resalemarket.common.consumer

import cats.effect.IO
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import io.circe.Json
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import fs2.kafka.*
import resalemarket.common.db.Database
import resalemarket.common.events.EventEnvelope
import resalemarket.common.metrics.Metrics
import resalemarket.common.outbox.KafkaConfig
import resalemarket.common.testkit.{TestKafka, TestPostgres}

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.*

class IdempotentConsumerIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 4.minutes

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  private val Ddl =
    sql"""create table processed_events (
            event_id uuid primary key, event_type text not null, processed_at timestamptz not null default now());
          create table applied (event_id uuid not null, aggregate_id uuid not null)""".update.run.void

  private val db = ResourceSuiteLocalFixture(
    "db",
    TestPostgres.container.flatMap { pg =>
      Database.transactor(TestPostgres.config(pg, "postgres", "postgres", "public")).evalTap(Ddl.transact(_))
    }
  )
  private val kafka          = ResourceSuiteLocalFixture("kafka", TestKafka.container)
  override def munitFixtures = List(db, kafka)

  private def bootstrap = kafka().getBootstrapServers

  private val MaxAttempts = 3
  private val Processed   = ProcessedEventsConfig("processed_events", 1.day, 1.hour)
  private val metrics     = Metrics.unregistered()

  private def recorded(topic: String, outcome: String): Long =
    metrics.consumerRecords.labelValues(topic, topic.replace("events-", "group-"), outcome).get().toLong

  /** Records every handler run per event id; `Boom` always fails, `Flaky` fails twice, then succeeds. */
  private val runs = ConcurrentHashMap[UUID, Int]()

  private val handler: EventEnvelope => ConnectionIO[Unit] = e =>
    FC.delay(runs.merge(e.eventId, 1, _ + _).toInt).flatMap { run =>
      e.eventType match
        case "Boom"              => FC.raiseError(RuntimeException("boom"))
        case "Flaky" if run <= 2 => FC.raiseError(RuntimeException(s"flaky run $run"))
        case _                   => sql"insert into applied values (${e.eventId}, ${e.aggregateId})".update.run.void
    }

  private def envelope(aggregate: UUID, eventType: String = "Thing") =
    IO.randomUUID.map(EventEnvelope(_, eventType, 1, aggregate, Instant.now(), "test", Json.obj()))

  private def json(e: EventEnvelope) = e.asJson.noSpaces

  /** A fresh topic and DLQ, and a running consumer for the duration of `body`. */
  private def withConsumer[A](body: (String, String) => IO[A]): IO[A] =
    IO.randomUUID.flatMap { id =>
      val topic  = s"events-$id"
      val dlq    = s"$topic.dlq"
      val config = ConsumerConfig(
        s"group-$id",
        topic,
        dlq,
        MaxAttempts,
        retryInitial = 50.millis,
        retryMax = 200.millis,
        commitInterval = 200.millis
      )
      TestKafka.createTopic(bootstrap, topic) >> TestKafka.createTopic(bootstrap, dlq) >>
        IdempotentConsumer
          .runInBackground(db(), KafkaConfig(bootstrap, 10.seconds), config, Processed, handler, IO.unit, metrics)
          .use(_ => body(topic, dlq))
    }

  private def send(topic: String, records: List[(String, String)]): IO[Unit] =
    KafkaProducer
      .resource(ProducerSettings[IO, String, String].withBootstrapServers(bootstrap))
      .use(p => p.produce(ProducerRecords(records.map((k, v) => ProducerRecord(topic, k, v)))).flatten.void)

  private def appliedCount(aggregate: UUID): IO[Int] =
    sql"select count(*) from applied where aggregate_id = $aggregate".query[Int].unique.transact(db())

  private def eventually(what: String)(check: IO[Boolean]): IO[Unit] =
    (check, IO.sleep(200.millis)).tupled
      .map(_._1)
      .iterateUntil(identity)
      .void
      .timeoutTo(60.seconds, IO.raiseError(AssertionError(s"timed out waiting for $what")))

  private def header(r: ConsumerRecord[String, String], key: String) = r.headers(key).map(_.as[String])

  test("the same event delivered twice changes state once"):
    withConsumer { (topic, _) =>
      for
        agg    <- IO.randomUUID
        first  <- envelope(agg)
        second <- envelope(agg)
        key = agg.toString
        _ <- send(topic, List(key -> json(first), key -> json(first), key -> json(second)))
        _ <- eventually("both events")(appliedCount(agg).map(_ == 2))
        _ <- eventually("the outcome metrics")(IO(recorded(topic, "applied") == 2 && recorded(topic, "duplicate") == 1))
        firstRows <- sql"select count(*) from applied where event_id = ${first.eventId}"
          .query[Int]
          .unique
          .transact(db())
      yield assertEquals(firstRows, 1)
    }

  test("duplicates processed concurrently on different partitions are applied once"):
    withConsumer { (topic, _) =>
      for
        agg    <- IO.randomUUID
        events <- envelope(agg).replicateA(100)
        // each event twice, under unrelated keys, so the copies land on different partitions and race
        records <- events.flatTraverse(e =>
          (IO.randomUUID, IO.randomUUID).mapN((a, b) => List(a, b).map(_.toString -> json(e)))
        )
        _     <- send(topic, records)
        _     <- eventually("100 events")(appliedCount(agg).map(_ >= 100))
        _     <- IO.sleep(3.seconds)
        count <- appliedCount(agg)
      yield assertEquals(count, 100)
    }

  test("twenty parallel deliveries of one event: one applies, the rest are duplicates"):
    for
      agg      <- IO.randomUUID
      e        <- envelope(agg)
      outcomes <- List.fill(20)(IdempotentConsumer.applyOnce(db(), "processed_events", e, handler)).parSequence
      count    <- appliedCount(agg)
    yield
      assertEquals(outcomes.count(_ == Outcome.Applied), 1)
      assertEquals(outcomes.count(_ == Outcome.Duplicate), 19)
      assertEquals(count, 1)

  test("a poison message lands in the DLQ with its metadata and does not block the partition"):
    withConsumer { (topic, dlq) =>
      for
        agg    <- IO.randomUUID
        before <- envelope(agg)
        after  <- envelope(agg)
        key = agg.toString
        _    <- send(topic, List(key -> json(before), key -> "not json at all", key -> json(after)))
        _    <- eventually("the events around the poison message")(appliedCount(agg).map(_ == 2))
        _    <- eventually("the outcome metrics")(IO(recorded(topic, "applied") == 2))
        dead <- TestKafka.readAll(bootstrap, dlq, idle = 5.seconds)
      yield
        assertEquals(dead.map(_.value), List("not json at all"))
        assertEquals(recorded(topic, "dead_lettered"), 1L)
        val r = dead.head
        assertEquals(r.key, key)
        assertEquals(header(r, "dlq-original-topic"), Some(topic))
        assertEquals(header(r, "dlq-original-offset"), Some("1"))
        assertEquals(header(r, "dlq-failure-kind"), Some("Permanent"))
        assertEquals(header(r, "dlq-attempts"), Some("1"))
        assert(header(r, "dlq-error").exists(_.contains("ParsingFailure")), header(r, "dlq-error"))
    }

  test(s"a failing handler is tried $MaxAttempts times, dead-lettered, and the partition moves on"):
    withConsumer { (topic, dlq) =>
      for
        agg   <- IO.randomUUID
        boom  <- envelope(agg, "Boom")
        after <- envelope(agg)
        key = agg.toString
        _    <- send(topic, List(key -> json(boom), key -> json(after)))
        _    <- eventually("the event after the failing one")(appliedCount(agg).map(_ == 1))
        dead <- TestKafka.readAll(bootstrap, dlq, idle = 5.seconds)
      yield
        assertEquals(dead.map(_.value), List(json(boom)))
        assertEquals(header(dead.head, "dlq-failure-kind"), Some("Retryable"))
        assertEquals(header(dead.head, "dlq-attempts"), Some(MaxAttempts.toString))
        assertEquals(runs.get(boom.eventId), MaxAttempts)
    }

  test("a transient failure is retried until it succeeds"):
    withConsumer { (topic, dlq) =>
      for
        agg   <- IO.randomUUID
        flaky <- envelope(agg, "Flaky")
        _     <- send(topic, List(agg.toString -> json(flaky)))
        _     <- eventually("the flaky event")(appliedCount(agg).map(_ == 1))
        dead  <- TestKafka.readAll(bootstrap, dlq, idle = 5.seconds)
      yield
        assertEquals(dead, Nil)
        assertEquals(runs.get(flaky.eventId), 3)
    }

  test("shutdown finishes in-flight work and commits its offsets"):
    IO.randomUUID.flatMap { id =>
      val topic = s"events-$id"
      val group = s"group-$id"
      // the periodic commit never fires within the test: only the graceful stop can have committed
      val config = ConsumerConfig(
        group,
        topic,
        s"$topic.dlq",
        MaxAttempts,
        50.millis,
        200.millis,
        10.minutes
      )
      val consumer =
        IdempotentConsumer.runInBackground(
          db(),
          KafkaConfig(bootstrap, 10.seconds),
          config,
          Processed,
          handler,
          IO.unit
        )
      for
        _      <- TestKafka.createTopic(bootstrap, topic)
        agg    <- IO.randomUUID
        events <- envelope(agg).replicateA(5)
        _      <- consumer.use(_ =>
          send(topic, events.map(e => agg.toString -> json(e))) >> eventually("5 events")(appliedCount(agg).map(_ == 5))
        )
        committed <- KafkaAdminClient
          .resource[IO](AdminClientSettings(bootstrap))
          .use(_.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata)
      yield assertEquals(committed.values.map(_.offset).sum, 5L)
    }

  test("failures are classified by what retrying can achieve"):
    assertEquals(FailureKind.of(io.circe.ParsingFailure("bad", RuntimeException())), FailureKind.Permanent)
    assertEquals(FailureKind.of(PermanentFailure("unsupported")), FailureKind.Permanent)
    assertEquals(FailureKind.of(java.sql.SQLTransientConnectionException("pool timeout")), FailureKind.Infrastructure)
    assertEquals(FailureKind.of(java.sql.SQLException("refused", "08001")), FailureKind.Infrastructure)
    assertEquals(FailureKind.of(java.sql.SQLException("deadlock", "40P01")), FailureKind.Retryable)
    assertEquals(FailureKind.of(RuntimeException("bug")), FailureKind.Retryable)
