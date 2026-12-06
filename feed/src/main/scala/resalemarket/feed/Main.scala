package resalemarket.feed

import cats.effect.{IO, IOApp}
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import pureconfig.ConfigReader
import resalemarket.common.config.ConfigLoader
import resalemarket.common.consumer.{ConsumerConfig, EventConsumer}
import resalemarket.common.http.{HttpConfig, HttpServer}
import resalemarket.common.metrics.Metrics
import resalemarket.common.outbox.KafkaConfig
import resalemarket.feed.db.{FeedRepository, FollowsRepository}
import resalemarket.feed.http.FeedRoutes

import scala.concurrent.duration.FiniteDuration

final case class FeedSettings(itemTtl: FiniteDuration, followersPageSize: Int) derives ConfigReader

final case class FeedConfig(
    http: HttpConfig,
    dynamodb: DynamoDbConfig,
    kafka: KafkaConfig,
    listingEvents: ConsumerConfig,
    feed: FeedSettings
) derives ConfigReader

object Main extends IOApp.Simple:

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  def run: IO[Unit] =
    val app = for
      config      <- ConfigLoader.load[FeedConfig].toResource
      metrics     <- Metrics.create.toResource
      dynamo      <- DynamoDb.client(config.dynamodb)
      tablesReady <- DynamoDb.prepareInBackground(dynamo, config.dynamodb)
      follows    = FollowsRepository(dynamo, config.dynamodb.followsTable, config.feed.followersPageSize)
      feed       = FeedRepository(dynamo, config.dynamodb.feedTable)
      projection = FeedProjection(follows, feed, config.feed.itemTtl)
      _ <- EventConsumer.runInBackground(
        config.kafka,
        config.listingEvents,
        projection,
        tablesReady,
        DynamoDb.failureKind,
        metrics
      )
      readiness = List(DynamoDb.readinessCheck(dynamo, config.dynamodb))
      _ <- HttpServer.withStandardRoutes("feed", config.http, readiness, metrics, FeedRoutes(follows, feed))
    yield ()
    app.useForever
