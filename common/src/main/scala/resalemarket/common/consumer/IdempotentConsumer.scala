package resalemarket.common.consumer

import cats.effect.std.Random
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import fs2.kafka.*
import io.circe.parser.decode
import org.typelevel.log4cats.{Logger, LoggerFactory}
import pureconfig.ConfigReader
import resalemarket.common.events.EventEnvelope
import resalemarket.common.outbox.KafkaConfig
import resalemarket.common.{Backoff, Retry}

import java.net.ConnectException
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.{SQLException, SQLRecoverableException, SQLTransientException}
import scala.concurrent.duration.*

/** `maxAttempts` applies to ordinary failures only: see [[FailureKind]]. */
final case class ConsumerConfig(
    groupId: String,
    topic: String,
    dlqTopic: String,
    processedTable: String,
    maxAttempts: Int,
    retryInitial: FiniteDuration,
    retryMax: FiniteDuration,
    commitInterval: FiniteDuration,
    retention: FiniteDuration,
    cleanupInterval: FiniteDuration,
    shutdownTimeout: FiniteDuration = 20.seconds
) derives ConfigReader:
  def backoff: Backoff = Backoff(retryInitial, retryMax)

/** Raised by a handler for a record that can never be processed, e.g. an unsupported schema version. */
final class PermanentFailure(message: String) extends RuntimeException(message)

enum FailureKind:
  /** Retrying cannot help (malformed record): dead-letter at once. */
  case Permanent

  /** The database is unreachable, so no record could be processed: retry without limit, never dead-letter. */
  case Infrastructure

  /** Anything else: `maxAttempts` attempts with backoff, then dead-letter. */
  case Retryable

object FailureKind:
  def of(e: Throwable): FailureKind = e match
    case _: io.circe.Error | _: PermanentFailure                                              => Permanent
    case _: SQLTransientException | _: SQLRecoverableException | _: ConnectException          => Infrastructure
    case s: SQLException if Option(s.getSQLState).exists(_.startsWith("08")) /* connection */ => Infrastructure
    case _                                                                                    => Retryable

enum Outcome:
  case Applied, Duplicate
  case DeadLettered(kind: FailureKind, attempts: Int)

/** Applies each event at most once per `eventId` (at-least-once delivery, effectively-once effect). The record's effect
  * and its id in `processedTable` commit in one transaction; the Kafka offset is committed afterwards, so a crash in
  * between redelivers a record that is then skipped as a duplicate.
  */
final class IdempotentConsumer private (
    xa: Transactor[IO],
    config: ConsumerConfig,
    handler: EventEnvelope => ConnectionIO[Unit],
    dlq: KafkaProducer[IO, Array[Byte], Array[Byte]],
    random: Random[IO],
    logger: Logger[IO]
):

  def process(record: ConsumerRecord[Array[Byte], Array[Byte]]): IO[Outcome] =
    // `failures` counts only Retryable ones: an outage must not use up a record's attempts
    def attempt(n: Int, failures: Int): IO[Outcome] =
      IO.fromEither(IdempotentConsumer.decodeEnvelope(record.value))
        .flatMap(IdempotentConsumer.applyOnce(xa, config.processedTable, _, handler))
        .handleErrorWith { e =>
          FailureKind.of(e) match
            case kind @ FailureKind.Permanent => deadLetter(record, e, kind, n + 1)
            case kind @ FailureKind.Retryable if failures + 1 >= config.maxAttempts =>
              deadLetter(record, e, kind, n + 1)
            case kind =>
              val next = if kind == FailureKind.Retryable then failures + 1 else failures
              logger.warn(s"${where(record)} failed ($kind, attempt ${n + 1}): $e") >>
                Retry.jittered(config.backoff, n, random).flatMap(IO.sleep) >> attempt(n + 1, next)
        }
    attempt(0, 0)

  private def deadLetter(
      record: ConsumerRecord[Array[Byte], Array[Byte]],
      error: Throwable,
      kind: FailureKind,
      attempts: Int
  ): IO[Outcome] =
    val metadata = Headers(
      Header("dlq-original-topic", record.topic),
      Header("dlq-original-partition", record.partition.toString),
      Header("dlq-original-offset", record.offset.toString),
      Header("dlq-consumer-group", config.groupId),
      Header("dlq-failure-kind", kind.toString),
      Header("dlq-attempts", attempts.toString),
      Header("dlq-error", s"${error.getClass.getName}: ${error.getMessage}".take(2000))
    )
    val out  = ProducerRecord(config.dlqTopic, record.key, record.value).withHeaders(record.headers.concat(metadata))
    val send = dlq.produceOne_(out).flatten.void
    // the offset must not be committed before the record is safely in the DLQ
    Retry.forever(send, config.backoff)((e, n) => logger.warn(s"DLQ write failed (attempt $n): ${e.getMessage}")) >>
      logger
        .error(s"${where(record)} sent to ${config.dlqTopic} ($kind, $attempts attempts): $error")
        .as(Outcome.DeadLettered(kind, attempts))

  private def where(r: ConsumerRecord[?, ?]) = s"${r.topic}-${r.partition}@${r.offset}"

object IdempotentConsumer:

  def decodeEnvelope(value: Array[Byte]): Either[Throwable, EventEnvelope] =
    Option(value).toRight(PermanentFailure("record has no value")).flatMap(v => decode[EventEnvelope](String(v, UTF_8)))

  def applyOnce(
      xa: Transactor[IO],
      table: String,
      envelope: EventEnvelope,
      handler: EventEnvelope => ConnectionIO[Unit]
  ): IO[Outcome] =
    ProcessedEvents
      .markNew(table, envelope)
      .ifM(handler(envelope).as(Outcome.Applied), Outcome.Duplicate.pure[ConnectionIO])
      .transact(xa)

  def cleanupOnce(xa: Transactor[IO], config: ConsumerConfig): IO[Int] =
    ProcessedEvents.deleteBefore(config.processedTable, config.retention, limit = 10000).transact(xa)

  /** Consumes once `ready` completes, until released. Partitions are processed in parallel, records of one partition in
    * order. On release it stops fetching, finishes in-flight records and commits their offsets.
    */
  def runInBackground(
      xa: Transactor[IO],
      kafka: KafkaConfig,
      config: ConsumerConfig,
      handler: EventEnvelope => ConnectionIO[Unit],
      ready: IO[Unit]
  )(using lf: LoggerFactory[IO]): Resource[IO, Unit] =
    val logger   = lf.getLoggerFromName(s"consumer-${config.topic}")
    val settings = ConsumerSettings[IO, Array[Byte], Array[Byte]]
      .withBootstrapServers(kafka.bootstrapServers)
      .withGroupId(config.groupId)
      .withAutoOffsetReset(AutoOffsetReset.Earliest)
      .withIsolationLevel(IsolationLevel.ReadCommitted)
      .withEnableAutoCommit(false)
    val dlqSettings = ProducerSettings[IO, Array[Byte], Array[Byte]]
      .withBootstrapServers(kafka.bootstrapServers)
      .withAcks(Acks.All)
      .withEnableIdempotence(true)
      .withDeliveryTimeout(kafka.deliveryTimeout)
      .withRequestTimeout(kafka.deliveryTimeout / 2)

    def consuming(c: IdempotentConsumer, current: Ref[IO, Option[KafkaConsumer[IO, ?, ?]]]): IO[Unit] =
      KafkaConsumer.resource(settings).use { kc =>
        current.set(Some(kc)) >> kc.subscribeTo(config.topic) >>
          kc.partitionedStream
            .map(_.evalMap(r => c.process(r.record).as(r.offset)))
            .parJoinUnbounded
            .through(commitBatchWithin(500, config.commitInterval))
            .compile
            .drain
      }

    def supervised(
        c: IdempotentConsumer,
        current: Ref[IO, Option[KafkaConsumer[IO, ?, ?]]],
        stopping: Ref[IO, Boolean]
    ): IO[Unit] =
      consuming(c, current).handleErrorWith { e =>
        stopping.get.flatMap { stop =>
          if stop then IO.unit
          else
            logger.warn(s"Consuming '${config.topic}' failed, restarting: ${e.getMessage}") >>
              IO.sleep(config.retryMax.min(5.seconds)) >> supervised(c, current, stopping)
        }
      }

    val cleaning = (IO.sleep(config.cleanupInterval) >> cleanupOnce(xa, config)
      .flatMap(n => logger.info(s"Deleted $n processed-event ids").whenA(n > 0))
      .handleErrorWith(e => logger.warn(s"Processed-events cleanup failed: ${e.getMessage}"))).foreverM

    for
      dlq      <- KafkaProducer.resource(dlqSettings)
      random   <- Random.scalaUtilRandom[IO].toResource
      current  <- Ref[IO].of(Option.empty[KafkaConsumer[IO, ?, ?]]).toResource
      stopping <- Ref[IO].of(false).toResource
      consumer = new IdempotentConsumer(xa, config, handler, dlq, random, logger)
      _ <- cleaning.background
      _ <- Resource.make((ready >> supervised(consumer, current, stopping)).start) { fiber =>
        stopping.set(true) >> current.get.flatMap(_.traverse_(_.stopConsuming)) >>
          fiber.join.void
            .timeoutTo(config.shutdownTimeout, logger.warn("Consumer did not stop in time") >> fiber.cancel)
      }
    yield ()
