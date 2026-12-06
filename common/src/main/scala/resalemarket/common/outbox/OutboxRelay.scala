package resalemarket.common.outbox

import cats.data.NonEmptyList
import cats.effect.std.Random
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import cats.~>
import doobie.*
import doobie.implicits.*
import doobie.util.transactor.Transactor
import fs2.kafka.*
import io.circe.syntax.*
import org.typelevel.log4cats.LoggerFactory
import pureconfig.ConfigReader
import resalemarket.common.events.EventEnvelope
import resalemarket.common.metrics.Metrics
import resalemarket.common.{Backoff, CorrelationId, Retry}

import scala.concurrent.duration.*

final case class KafkaConfig(bootstrapServers: String, deliveryTimeout: FiniteDuration) derives ConfigReader

/** `relayId` is the Kafka transactional id: stable per relay instance and unique across running instances. */
final case class OutboxConfig(
    relayId: String,
    table: String,
    topic: String,
    batchSize: Int,
    pollInterval: FiniteDuration,
    retention: FiniteDuration,
    cleanupInterval: FiniteDuration
) derives ConfigReader

final class OutboxRelay private (
    xa: Transactor[IO],
    producer: TransactionalKafkaProducer.WithoutOffsets[IO, String, String],
    config: OutboxConfig,
    lift: IO ~> ConnectionIO,
    metrics: Metrics
):

  /** One round, inside a DB transaction and a Kafka transaction: lock, publish, mark. Row locks are held until Kafka
    * commits, so a parallel relay skips these rows. A failed round is aborted in Kafka and rolled back in the DB. A
    * crash between the Kafka commit and the DB commit republishes the round: delivery is at-least-once.
    */
  def publishOnce: IO[Int] = publishRound.map(_.size)

  /** The events published in this round, once both transactions have committed. */
  def publishRound: IO[List[EventEnvelope]] =
    val round = for
      batch       <- Outbox.lockBatch(config.table, config.batchSize)
      unpublished <- NonEmptyList.fromList(batch.map(_.envelope.aggregateId).distinct) match
        case Some(ids) => Outbox.unpublished(config.table, ids)
        case None      => List.empty.pure[ConnectionIO]
      ready = Outbox.publishable(batch, unpublished)
      _ <- NonEmptyList.fromList(ready).traverse_[ConnectionIO, Int] { rows =>
        lift(producer.produceWithoutOffsets(ProducerRecords(rows.toList.map(record)))) >>
          Outbox.markPublished(config.table, rows.map(_.seq))
      }
    yield ready.map(_.envelope)
    round
      .transact(xa)
      .flatTap(published =>
        IO(metrics.outboxPublished.labelValues(config.topic).inc(published.size.toDouble)).whenA(published.nonEmpty)
      )

  private def record(row: OutboxRow): ProducerRecord[String, String] =
    val e = row.envelope
    // also as headers, so tools and consumers can trace a record without parsing it
    ProducerRecord(config.topic, e.aggregateId.toString, e.asJson.noSpaces).withHeaders(
      Headers(Header(CorrelationId.Header.toString, e.correlationId), Header("event-type", e.eventType))
    )

object OutboxRelay:

  def apply(
      xa: Transactor[IO],
      kafka: KafkaConfig,
      config: OutboxConfig,
      metrics: Metrics = Metrics.unregistered()
  ): Resource[IO, OutboxRelay] =
    val timeout  = kafka.deliveryTimeout
    val settings = TransactionalProducerSettings(
      config.relayId,
      ProducerSettings[IO, String, String]
        .withBootstrapServers(kafka.bootstrapServers)
        .withDeliveryTimeout(timeout)
        .withRequestTimeout(timeout / 2)
        .withProperty("max.block.ms", timeout.toMillis.toString) // metadata and commit waits while Kafka is down
    )
    for
      producer <- TransactionalKafkaProducer.resource(settings)
      lift     <- WeakAsync.liftK[IO, ConnectionIO]
    yield new OutboxRelay(xa, producer, config, lift, metrics)

  def cleanupOnce(xa: Transactor[IO], config: OutboxConfig): IO[Int] =
    Outbox.deletePublishedBefore(config.table, config.retention, limit = 10000).transact(xa)

  /** Publishes once `ready` completes (e.g. migrations applied) until released. After a failure the producer is
    * discarded and recreated: a producer whose transaction timed out may be unusable.
    */
  def runInBackground(
      xa: Transactor[IO],
      kafka: KafkaConfig,
      config: OutboxConfig,
      ready: IO[Unit],
      metrics: Metrics = Metrics.unregistered()
  )(using lf: LoggerFactory[IO]): Resource[IO, Unit] =
    val logger  = lf.getLoggerFromName("outbox-relay")
    val backoff = Backoff(200.millis, 30.seconds)

    def publishing(failures: Ref[IO, Int]): IO[Nothing] =
      OutboxRelay(xa, kafka, config, metrics).use { relay =>
        (relay.publishRound <* failures.set(0))
          .flatTap(
            _.traverse_(e =>
              logger.debug(Map("correlationId" -> e.correlationId, "eventId" -> e.eventId.toString))(
                s"Published ${e.eventType} ${e.eventId} to ${config.topic}"
              )
            )
          )
          .flatMap(published => IO.sleep(config.pollInterval).whenA(published.size < config.batchSize))
          .foreverM
      }

    def supervised(random: Random[IO], failures: Ref[IO, Int]): IO[Nothing] =
      publishing(failures).handleErrorWith { e =>
        failures.getAndUpdate(_ + 1).flatMap { n =>
          logger.warn(s"Publishing to '${config.topic}' failed (attempt ${n + 1}): ${e.getMessage}") >>
            Retry.jittered(backoff, n, random).flatMap(IO.sleep)
        } >> supervised(random, failures)
      }

    val cleaning = (IO.sleep(config.cleanupInterval) >> cleanupOnce(xa, config)
      .flatMap(n => logger.info(s"Deleted $n published outbox rows").whenA(n > 0))
      .handleErrorWith(e => logger.warn(s"Outbox cleanup failed: ${e.getMessage}"))).foreverM

    // backlog and age of the oldest unpublished row, for alerting on a relay that is stuck or behind
    val sampling = (Outbox
      .backlog(config.table)
      .transact(xa)
      .flatMap { (count, age) =>
        IO {
          metrics.outboxBacklog.labelValues(config.table).set(count.toDouble)
          metrics.outboxOldestAge.labelValues(config.table).set(age)
        }
      }
      .handleErrorWith(e => logger.debug(s"Outbox sampling failed: ${e.getMessage}")) >> IO.sleep(5.seconds)).foreverM

    val run = (Random.scalaUtilRandom[IO], Ref[IO].of(0)).flatMapN((r, f) =>
      (supervised(r, f), cleaning, sampling).parTupled.void
    )
    (ready >> run).background.void
