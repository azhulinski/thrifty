package resalemarket.orders

import cats.effect.std.Random
import cats.effect.{IO, IOApp, Resource}
import doobie.hikari.HikariTransactor
import cats.syntax.all.*
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.db.{Database, DbConfig}
import resalemarket.common.http.{HttpConfig, HttpServer}
import resalemarket.common.metrics.Metrics
import resalemarket.common.outbox.{KafkaConfig, OutboxConfig, OutboxRelay}
import resalemarket.orders.clients.{ClientConfig, ListingsClient, PaymentsClient}
import resalemarket.orders.http.{DemoRoutes, OrderRoutes}
import resalemarket.orders.saga.{SagaConfig, SagaMetrics, SagaWorker}

final case class OrdersConfig(
    http: HttpConfig,
    db: DbConfig,
    kafka: KafkaConfig,
    outbox: OutboxConfig,
    listings: ClientConfig,
    payments: ClientConfig,
    saga: SagaConfig
) derives ConfigReader

object Main extends IOApp.Simple:

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  def run: IO[Unit] =
    val app = for
      config  <- ConfigLoader.load[OrdersConfig].toResource
      metrics <- Metrics.create.toResource
      xa      <- Database.transactor(config.db, "orders-api")
      // bulkhead: polling clients can exhaust the API pool, but never the saga that answers them
      workerXa <-
        if config.db.backgroundPoolSize > 0 then
          Database.transactor(config.db, "orders-background", Some(config.db.backgroundPoolSize))
        else Resource.pure[IO, HikariTransactor[IO]](xa)
      migrations <- Database.migrateInBackground(xa, config.db.schema)
      _          <- Database.poolMetrics(xa, "orders-api", metrics)
      _          <- Database.poolMetrics(workerXa, "orders-background", metrics).whenA(workerXa ne xa)
      _          <- OutboxRelay.runInBackground(workerXa, config.kafka, config.outbox, migrations.applied, metrics)
      client     <- EmberClientBuilder.default[IO].build
      random     <- Random.scalaUtilRandom[IO].toResource
      worker     <- SagaWorker(
        workerXa,
        ListingsClient(client, config.listings, random),
        PaymentsClient(client, config.payments, random),
        config.saga,
        config.outbox.table,
        SagaMetrics(metrics.registry)
      ).toResource
      _ <- SagaWorker.runInBackground(worker, config.saga, migrations.applied)
      readiness = List(Database.readinessCheck(xa), migrations.readiness)
      _ <- HttpServer.withStandardRoutes(
        "orders",
        config.http,
        readiness,
        metrics,
        OrderRoutes(OrderService(xa, config.outbox.table)) <+> DemoRoutes()
      )
    yield ()
    app.useForever
