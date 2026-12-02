package resalemarket.listings

import cats.effect.{IO, IOApp}
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.db.{Database, DbConfig}
import resalemarket.common.http.{HttpConfig, HttpServer}
import resalemarket.listings.http.ListingRoutes

final case class ListingsConfig(http: HttpConfig, db: DbConfig) derives ConfigReader

object Main extends IOApp.Simple:

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  def run: IO[Unit] =
    val app = for
      config     <- ConfigLoader.load[ListingsConfig].toResource
      xa         <- Database.transactor(config.db)
      migrations <- Database.migrateInBackground(xa, config.db.schema)
      routes = ListingRoutes(ListingService(xa))
      _ <- HttpServer.withStandardRoutes("listings", config.http, List(Database.readinessCheck(xa), migrations), routes)
    yield ()
    app.useForever
