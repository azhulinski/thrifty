package resalemarket.listings.consumer

import cats.effect.IO
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import fs2.kafka.*
import io.circe.Json
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.noop.NoOpLogger
import org.typelevel.log4cats.slf4j.Slf4jFactory
import resalemarket.common.CorrelationId
import resalemarket.common.consumer.{ConsumerConfig, IdempotentConsumer, ProcessedEventsConfig}
import resalemarket.common.events.EventEnvelope
import resalemarket.common.outbox.KafkaConfig
import resalemarket.common.testkit.{TestKafka, TestPostgres}
import resalemarket.listings.ListingService
import resalemarket.listings.db.OrderViewSql
import resalemarket.listings.domain.*
import resalemarket.listings.reconciliation.{Reconciliation, ReconciliationConfig, Report}

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

/** The whole safety net: order events from Kafka build the view, and the view lets reconciliation release. */
class OrderEventsIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 4.minutes

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  private val db             = ResourceSuiteLocalFixture("listings-db", TestPostgres.migrated("listings"))
  private val kafka          = ResourceSuiteLocalFixture("kafka", TestKafka.container)
  override def munitFixtures = List(db, kafka)

  private def bootstrap = kafka().getBootstrapServers

  private given CorrelationId = CorrelationId.parse("order-events-test").get

  private val Topic = "order-events"
  private val Dlq   = "order-events.dlq"

  private def consumerConfig = ConsumerConfig(
    "listings-order-view",
    Topic,
    Dlq,
    maxAttempts = 3,
    retryInitial = 50.millis,
    retryMax = 200.millis,
    commitInterval = 200.millis
  )

  private def event(order: UUID, listing: UUID, tpe: String, status: String) =
    IO.randomUUID.map { id =>
      EventEnvelope(
        id,
        tpe,
        1,
        order,
        Instant.now(),
        s"checkout-$order",
        Json.obj("orderId" -> order.asJson, "listingId" -> listing.asJson, "status" -> status.asJson)
      )
    }

  private def eventually(what: String)(check: IO[Boolean]): IO[Unit] =
    (check, IO.sleep(200.millis)).tupled
      .map(_._1)
      .iterateUntil(identity)
      .void
      .timeoutTo(60.seconds, IO.raiseError(AssertionError(s"timed out waiting for $what")))

  test("a cancelled order whose release never happened: event → view → reconciliation releases the listing"):
    val service = ListingService(db())
    for
      _       <- TestKafka.createTopic(bootstrap, Topic) >> TestKafka.createTopic(bootstrap, Dlq)
      order   <- IO.randomUUID
      seller  <- IO.randomUUID
      listing <- service.create(NewListing(seller, "Bike", "A bike", BigDecimal(420), "EUR"))
      _       <- service.execute(listing.id, ListingCommand.Reserve(order))
      _       <- sql"update listings set updated_at = now() - interval '1 hour' where id = ${listing.id}".update.run
        .transact(db())
      created   <- event(order, listing.id, "OrderCreated", "PENDING")
      cancelled <- event(order, listing.id, "OrderCancelled", "CANCELLED")
      key = order.toString
      // the cancellation is delivered twice, with a poison record in between
      records = List(created, cancelled).map(e => key -> e.asJson.noSpaces) ++
        List(key -> "{broken", key -> cancelled.asJson.noSpaces)
      _ <- KafkaProducer
        .resource(ProducerSettings[IO, String, String].withBootstrapServers(bootstrap))
        .use(p => p.produce(ProducerRecords(records.map((k, v) => ProducerRecord(Topic, k, v)))).flatten)
      report <- IdempotentConsumer
        .runInBackground(
          db(),
          KafkaConfig(bootstrap, 10.seconds),
          consumerConfig,
          ProcessedEventsConfig("processed_events", 1.day, 1.hour),
          OrderViewProjection.handle,
          IO.unit
        )
        .use { _ =>
          eventually("the view to show the cancellation") {
            OrderViewSql.find(order).transact(db()).map(_.exists(_.status == OrderStatus.CANCELLED))
          } >> Reconciliation(db(), service, ReconciliationConfig(1.minute, 5.minutes, 100), NoOpLogger[IO]).runOnce
        }
      after     <- service.get(listing.id)
      processed <-
        sql"select count(*) from processed_events where event_id in (${created.eventId}, ${cancelled.eventId})"
          .query[Int]
          .unique
          .transact(db())
      dead <- TestKafka.readAll(bootstrap, Dlq, idle = 5.seconds)
    yield
      assertEquals(report, Report(released = 1))
      assertEquals(after.map(_.state.status), Right(ListingStatus.AVAILABLE))
      assertEquals(processed, 2)
      assertEquals(dead.map(_.value), List("{broken"))
