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
import resalemarket.common.{Backoff, Retry}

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
    lift: IO ~> ConnectionIO
):

  /** One round, inside a DB transaction and a Kafka transaction: lock, publish, mark. Row locks are held until Kafka
    * commits, so a parallel relay skips these rows. A failed round is aborted in Kafka and rolled back in the DB. A
    * crash between the Kafka commit and the DB commit republishes the round: delivery is at-least-once.
    */
  def publishOnce: IO[Int] =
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
    yield ready.size
    round.transact(xa)

  private def record(row: OutboxRow): ProducerRecord[String, String] =
    ProducerRecord(config.topic, row.envelope.aggregateId.toString, row.envelope.asJson.noSpaces)

object OutboxRelay:

  def apply(xa: Transactor[IO], kafka: KafkaConfig, config: OutboxConfig): Resource[IO, OutboxRelay] =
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
    yield new OutboxRelay(xa, producer, config, lift)

  def cleanupOnce(xa: Transactor[IO], config: OutboxConfig): IO[Int] =
    Outbox.deletePublishedBefore(config.table, config.retention, limit = 10000).transact(xa)

  /** Publishes once `ready` completes (e.g. migrations applied) until released. After a failure the producer is
    * discarded and recreated: a producer whose transaction timed out may be unusable.
    */
  def runInBackground(xa: Transactor[IO], kafka: KafkaConfig, config: OutboxConfig, ready: IO[Unit])(using
      lf: LoggerFactory[IO]
  ): Resource[IO, Unit] =
    val logger  = lf.getLoggerFromName("outbox-relay")
    val backoff = Backoff(200.millis, 30.seconds)

    def publishing(failures: Ref[IO, Int]): IO[Nothing] =
      OutboxRelay(xa, kafka, config).use { relay =>
        (relay.publishOnce <* failures.set(0))
          .flatMap(n => IO.sleep(config.pollInterval).whenA(n < config.batchSize))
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

    val run = (Random.scalaUtilRandom[IO], Ref[IO].of(0)).flatMapN((r, f) => IO.both(supervised(r, f), cleaning))
    (ready >> run).background.void
