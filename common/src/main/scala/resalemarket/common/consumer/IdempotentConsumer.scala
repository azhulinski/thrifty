package resalemarket.common.consumer

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import org.typelevel.log4cats.LoggerFactory
import pureconfig.ConfigReader
import resalemarket.common.events.EventEnvelope
import resalemarket.common.metrics.Metrics
import resalemarket.common.outbox.KafkaConfig

import scala.concurrent.duration.FiniteDuration

/** `retention` must outlast any redelivery: an offset reset older than this would apply events twice. */
final case class ProcessedEventsConfig(table: String, retention: FiniteDuration, cleanupInterval: FiniteDuration)
    derives ConfigReader

/** A PostgreSQL-backed [[EventConsumer]] that applies each event at most once per `eventId`: the handler's change and
  * the id in the processed-events table commit in one transaction, and the Kafka offset is committed afterwards, so a
  * redelivered record is skipped as a duplicate.
  */
object IdempotentConsumer:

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

  def cleanupOnce(xa: Transactor[IO], config: ProcessedEventsConfig): IO[Int] =
    ProcessedEvents.deleteBefore(config.table, config.retention, limit = 10000).transact(xa)

  def runInBackground(
      xa: Transactor[IO],
      kafka: KafkaConfig,
      config: ConsumerConfig,
      processed: ProcessedEventsConfig,
      handler: EventEnvelope => ConnectionIO[Unit],
      ready: IO[Unit],
      metrics: Metrics = Metrics.unregistered()
  )(using lf: LoggerFactory[IO]): Resource[IO, Unit] =
    val logger   = lf.getLoggerFromName(s"consumer-${config.topic}")
    val cleaning = (IO.sleep(processed.cleanupInterval) >> cleanupOnce(xa, processed)
      .flatMap(n => logger.info(s"Deleted $n processed-event ids").whenA(n > 0))
      .handleErrorWith(e => logger.warn(s"Processed-events cleanup failed: ${e.getMessage}"))).foreverM
    cleaning.background >>
      EventConsumer.runInBackground(kafka, config, applyOnce(xa, processed.table, _, handler), ready, metrics = metrics)
