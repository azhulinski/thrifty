package resalemarket.feed

import cats.effect.{IO, IOApp}
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.http.{HttpConfig, ServiceRuntime}

final case class FeedConfig(http: HttpConfig, dynamodb: DynamoDbConfig) derives ConfigReader

object Main extends IOApp.Simple:

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  def run: IO[Unit] =
    val app = for
      config <- ConfigLoader.load[FeedConfig].toResource
      dynamo <- DynamoDb.client(config.dynamodb)
      _      <- ServiceRuntime.httpServer("feed", config.http, List(DynamoDb.readinessCheck(dynamo)))
    yield ()
    app.useForever
