package resalemarket.listings

import cats.effect.{IO, IOApp}
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.consumer.{ConsumerConfig, IdempotentConsumer, ProcessedEventsConfig}
import resalemarket.common.db.{Database, DbConfig}
import resalemarket.common.http.{HttpConfig, HttpServer}
import resalemarket.common.outbox.{KafkaConfig, OutboxConfig, OutboxRelay}
import resalemarket.listings.consumer.OrderViewProjection
import resalemarket.listings.http.ListingRoutes
import resalemarket.listings.reconciliation.{Reconciliation, ReconciliationConfig}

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
      xa         <- Database.transactor(config.db)
      migrations <- Database.migrateInBackground(xa, config.db.schema)
      service = ListingService(xa, config.outbox.table)
      _ <- OutboxRelay.runInBackground(xa, config.kafka, config.outbox, migrations.applied)
      _ <- IdempotentConsumer.runInBackground(
        xa,
        config.kafka,
        config.orderEvents,
        config.processedEvents,
        OrderViewProjection.handle,
        migrations.applied
      )
      _ <- Reconciliation.runInBackground(xa, service, config.reconciliation, migrations.applied)
      readiness = List(Database.readinessCheck(xa), migrations.readiness)
      _ <- HttpServer.withStandardRoutes("listings", config.http, readiness, ListingRoutes(service))
    yield ()
    app.useForever
