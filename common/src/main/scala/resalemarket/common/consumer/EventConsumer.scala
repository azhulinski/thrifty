package resalemarket.common.consumer

import cats.effect.std.Random
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.kafka.*
import io.circe.parser.decode
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.typelevel.log4cats.{LoggerFactory, StructuredLogger}
import pureconfig.ConfigReader
import resalemarket.common.events.EventEnvelope
import resalemarket.common.outbox.KafkaConfig
import resalemarket.common.metrics.Metrics
import resalemarket.common.{Backoff, CorrelationId, Retry}

import java.net.ConnectException
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.{SQLException, SQLRecoverableException, SQLTransientException}
import java.util.concurrent.CompletionException
import scala.concurrent.duration.*

/** `maxAttempts` applies to ordinary failures only: see [[FailureKind]]. */
final case class ConsumerConfig(
    groupId: String,
    topic: String,
    dlqTopic: String,
    maxAttempts: Int,
    retryInitial: FiniteDuration,
    retryMax: FiniteDuration,
    commitInterval: FiniteDuration,
    shutdownTimeout: FiniteDuration = 20.seconds
) derives ConfigReader:
  def backoff: Backoff = Backoff(retryInitial, retryMax)

/** Raised by a handler for a record that can never be processed, e.g. an unsupported schema version. */
final class PermanentFailure(message: String) extends RuntimeException(message)

enum FailureKind:
  /** Retrying cannot help (malformed record): dead-letter at once. */
  case Permanent

  /** The store is unreachable, so no record could be processed: retry without limit, never dead-letter. */
  case Infrastructure

  /** Anything else: `maxAttempts` attempts with backoff, then dead-letter. */
  case Retryable

object FailureKind:

  /** `specific` lets a service classify its own store's errors (e.g. DynamoDB throttling) before the defaults. */
  def of(e: Throwable, specific: PartialFunction[Throwable, FailureKind] = PartialFunction.empty): FailureKind =
    e match
      case c: CompletionException if c.getCause != null                                   => of(c.getCause, specific)
      case _ if specific.isDefinedAt(e)                                                   => specific(e)
      case _: io.circe.Error | _: PermanentFailure                                        => Permanent
      case _: SQLTransientException | _: SQLRecoverableException | _: ConnectException    => Infrastructure
      case s: SQLException if Option(s.getSQLState).exists(_.startsWith("08")) /* conn */ => Infrastructure
      case _                                                                              => Retryable

enum Outcome:
  case Applied, Duplicate
  case DeadLettered(kind: FailureKind, attempts: Int)

/** Consumes a topic with at-least-once delivery: a record's offset is committed only after `apply` succeeded or the
  * record was dead-lettered. `apply` must therefore be idempotent (see [[IdempotentConsumer]] for one way).
  */
final class EventConsumer private (
    config: ConsumerConfig,
    apply: EventEnvelope => IO[Outcome],
    classify: PartialFunction[Throwable, FailureKind],
    dlq: KafkaProducer[IO, Array[Byte], Array[Byte]],
    random: Random[IO],
    logger: StructuredLogger[IO],
    metrics: Metrics
):

  def process(record: ConsumerRecord[Array[Byte], Array[Byte]]): IO[Outcome] =
    // the header lets even an undecodable record be traced
    val ctx = Map("correlationId" -> record.headers(CorrelationId.Header.toString).fold("")(_.as[String]))
    // `failures` counts only Retryable ones: an outage must not use up a record's attempts
    def attempt(n: Int, failures: Int): IO[Outcome] =
      IO.fromEither(EventConsumer.decodeEnvelope(record.value))
        .flatMap(e => apply(e).flatTap(logged(record, e, _)))
        .handleErrorWith { e =>
          FailureKind.of(e, classify) match
            case kind @ FailureKind.Permanent => deadLetter(record, e, kind, n + 1)
            case kind @ FailureKind.Retryable if failures + 1 >= config.maxAttempts =>
              deadLetter(record, e, kind, n + 1)
            case kind =>
              val next = if kind == FailureKind.Retryable then failures + 1 else failures
              logger.warn(ctx)(s"${where(record)} failed ($kind, attempt ${n + 1}): $e") >>
                Retry.jittered(config.backoff, n, random).flatMap(IO.sleep) >> attempt(n + 1, next)
        }
    attempt(0, 0).flatTap(o => IO(metrics.consumerRecords.labelValues(config.topic, config.groupId, label(o)).inc()))

  private def label(o: Outcome): String = o match
    case Outcome.Applied         => "applied"
    case Outcome.Duplicate       => "duplicate"
    case _: Outcome.DeadLettered => "dead_lettered"

  private def logged(record: ConsumerRecord[?, ?], e: EventEnvelope, o: Outcome): IO[Unit] =
    val ctx  = Map("correlationId" -> e.correlationId, "eventId" -> e.eventId.toString, "eventType" -> e.eventType)
    val verb = if o == Outcome.Duplicate then "Skipped duplicate" else "Applied"
    logger.info(ctx)(s"$verb ${e.eventType} ${e.eventId} from ${where(record)}")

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
        .error(Map("correlationId" -> record.headers(CorrelationId.Header.toString).fold("")(_.as[String])))(
          s"${where(record)} sent to ${config.dlqTopic} ($kind, $attempts attempts): $error"
        )
        .as(Outcome.DeadLettered(kind, attempts))

  private def where(r: ConsumerRecord[?, ?]) = s"${r.topic}-${r.partition}@${r.offset}"

object EventConsumer:

  /** Records not yet committed: end offset minus committed offset, summed over partitions (no commit yet: from 0). */
  def lag(end: Map[TopicPartition, Long], committed: Map[TopicPartition, OffsetAndMetadata]): Long =
    end.iterator.map((tp, e) => math.max(0L, e - committed.get(tp).flatMap(Option(_)).fold(0L)(_.offset))).sum

  def decodeEnvelope(value: Array[Byte]): Either[Throwable, EventEnvelope] =
    Option(value).toRight(PermanentFailure("record has no value")).flatMap(v => decode[EventEnvelope](String(v, UTF_8)))

  /** Consumes once `ready` completes, until released. Partitions are processed in parallel, records of one partition in
    * order. On release it stops fetching, finishes in-flight records and commits their offsets.
    */
  def runInBackground(
      kafka: KafkaConfig,
      config: ConsumerConfig,
      apply: EventEnvelope => IO[Outcome],
      ready: IO[Unit],
      classify: PartialFunction[Throwable, FailureKind] = PartialFunction.empty,
      metrics: Metrics = Metrics.unregistered()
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

    type Current = Ref[IO, Option[KafkaConsumer[IO, ?, ?]]]

    def consuming(c: EventConsumer, current: Current): IO[Unit] =
      KafkaConsumer.resource(settings).use { kc =>
        current.set(Some(kc)) >> kc.subscribeTo(config.topic) >>
          kc.partitionedStream
            .map(_.evalMap(r => c.process(r.record).as(r.offset)))
            .parJoinUnbounded
            .through(commitBatchWithin(500, config.commitInterval))
            .concurrently(fs2.Stream.repeatEval(sampleLag(kc) >> IO.sleep(5.seconds)))
            .compile
            .drain
      }

    def sampleLag(kc: KafkaConsumer[IO, ?, ?]): IO[Unit] =
      kc.assignment
        .flatMap { parts =>
          if parts.isEmpty then IO.pure(0L)
          else (kc.endOffsets(parts), kc.committed(parts)).mapN(EventConsumer.lag)
        }
        .flatMap(lag => IO(metrics.consumerLag.labelValues(config.topic, config.groupId).set(lag.toDouble)))
        .handleErrorWith(e => logger.debug(s"Lag sampling failed: ${e.getMessage}"))

    def supervised(c: EventConsumer, current: Current, stopping: Ref[IO, Boolean]): IO[Unit] =
      consuming(c, current).handleErrorWith { e =>
        stopping.get.flatMap { stop =>
          if stop then IO.unit
          else
            logger.warn(s"Consuming '${config.topic}' failed, restarting: ${e.getMessage}") >>
              IO.sleep(config.retryMax.min(5.seconds)) >> supervised(c, current, stopping)
        }
      }

    for
      dlq      <- KafkaProducer.resource(dlqSettings)
      random   <- Random.scalaUtilRandom[IO].toResource
      current  <- Ref[IO].of(Option.empty[KafkaConsumer[IO, ?, ?]]).toResource
      stopping <- Ref[IO].of(false).toResource
      consumer = new EventConsumer(config, apply, classify, dlq, random, logger, metrics)
      _ <- Resource.make((ready >> supervised(consumer, current, stopping)).start) { fiber =>
        stopping.set(true) >> current.get.flatMap(_.traverse_(_.stopConsuming)) >>
          fiber.join.void
            .timeoutTo(config.shutdownTimeout, logger.warn("Consumer did not stop in time") >> fiber.cancel)
      }
    yield ()
