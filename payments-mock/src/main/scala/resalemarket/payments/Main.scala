package resalemarket.payments

import cats.effect.{IO, IOApp}
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.http.{HttpConfig, HttpServer}

final case class PaymentsConfig(http: HttpConfig, behaviour: Behaviour) derives ConfigReader

object Main extends IOApp.Simple:

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  def run: IO[Unit] =
    val app = for
      config <- ConfigLoader.load[PaymentsConfig].toResource
      mock   <- PaymentsMock.create(config.behaviour).toResource
      _      <- HttpServer.withStandardRoutes("payments-mock", config.http, readiness = Nil, mock.routes)
    yield ()
    app.useForever
