package resalemarket.listings

import cats.effect.{IO, IOApp}
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.consumer.{ConsumerConfig, IdempotentConsumer, ProcessedEventsConfig}
import resalemarket.common.db.{Database, DbConfig}
import resalemarket.common.http.{HttpConfig, HttpServer}
import resalemarket.common.metrics.Metrics
import resalemarket.common.outbox.{KafkaConfig, OutboxConfig, OutboxRelay}
import resalemarket.listings.consumer.OrderViewProjection
import resalemarket.listings.http.ListingRoutes
import resalemarket.listings.reconciliation.{Reconciliation, ReconciliationConfig, ReconciliationMetrics}

final case class ListingsConfig(
    http: HttpConfig,
    db: DbConfig,
    kafka: KafkaConfig,
    outbox: OutboxConfig,
    orderEvents: ConsumerConfig,
    processedEvents: ProcessedEventsConfig,
    reconciliation: ReconciliationConfig
) derives ConfigReader

object Main extends IOApp.Simple:

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  def run: IO[Unit] =
    val app = for
      config     <- ConfigLoader.load[ListingsConfig].toResource
      metrics    <- Metrics.create.toResource
      xa         <- Database.transactor(config.db)
      migrations <- Database.migrateInBackground(xa, config.db.schema)
      _          <- Database.poolMetrics(xa, config.db.schema, metrics)
      service = ListingService(xa, config.outbox.table)
      _ <- OutboxRelay.runInBackground(xa, config.kafka, config.outbox, migrations.applied, metrics)
      _ <- IdempotentConsumer.runInBackground(
        xa,
        config.kafka,
        config.orderEvents,
        config.processedEvents,
        OrderViewProjection.handle,
        migrations.applied,
        metrics
      )
      _ <- Reconciliation.runInBackground(
        xa,
        service,
        config.reconciliation,
        migrations.applied,
        ReconciliationMetrics(metrics.registry)
      )
      readiness = List(Database.readinessCheck(xa), migrations.readiness)
      _ <- HttpServer.withStandardRoutes("listings", config.http, readiness, metrics, ListingRoutes(service))
    yield ()
    app.useForever
