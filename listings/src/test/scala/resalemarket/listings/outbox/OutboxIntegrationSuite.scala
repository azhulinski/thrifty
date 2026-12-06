package resalemarket.listings.outbox

import cats.data.NonEmptyList
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import io.circe.Json
import io.circe.parser.decode
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.implicits.*
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import resalemarket.common.CorrelationId
import resalemarket.common.events.EventEnvelope
import resalemarket.common.metrics.Metrics
import resalemarket.common.outbox.{KafkaConfig, Outbox, OutboxConfig, OutboxRelay}
import resalemarket.common.testkit.{TestKafka, TestPostgres}
import resalemarket.listings.ListingService
import resalemarket.listings.http.ListingJson.*
import resalemarket.listings.http.ListingRoutes

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

class OutboxIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 4.minutes

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  private val db             = ResourceSuiteLocalFixture("listings-db", TestPostgres.migrated("listings"))
  private val kafka          = ResourceSuiteLocalFixture("kafka", TestKafka.container)
  override def munitFixtures = List(db, kafka)

  private def bootstrap = kafka().getBootstrapServers

  private def outboxConfig(topic: String, batchSize: Int = 100) =
    OutboxConfig(
      s"relay-${UUID.randomUUID()}",
      "outbox",
      topic,
      batchSize,
      pollInterval = 20.millis,
      retention = 7.days,
      cleanupInterval = 1.hour
    )

  private def kafkaConfig = KafkaConfig(bootstrap, deliveryTimeout = 4.seconds)

  private def relaying(topic: String): Resource[IO, Unit] =
    val config = outboxConfig(topic)
    OutboxRelay.runInBackground(db(), kafkaConfig, config, IO.unit)

  private val newTopic: IO[String] =
    IO.randomUUID.map(u => s"listing-events-$u").flatTap(TestKafka.createTopic(bootstrap, _))

  private def unpublished(ids: List[UUID]): IO[Int] =
    (fr"select count(*) from outbox where published_at is null and" ++
      Fragments.in(fr"aggregate_id", NonEmptyList.fromListUnsafe(ids))).query[Int].unique.transact(db())

  private def awaitPublished(ids: List[UUID], within: FiniteDuration = 60.seconds): IO[Unit] =
    unpublished(ids).flatMap(n => (IO.sleep(100.millis) >> awaitPublished(ids, within)).whenA(n > 0)).timeout(within)

  private def events(topic: String, keys: Set[UUID]): IO[List[EventEnvelope]] =
    TestKafka.readAll(bootstrap, topic).map { records =>
      records
        .filter(r => keys.contains(UUID.fromString(r.key)))
        .map(r => decode[EventEnvelope](r.value).fold(throw _, identity))
    }

  private val app = Resource.eval(IO(ListingRoutes(ListingService(db())).orNotFound))

  private def call(method: Method, path: String, body: Json, correlationId: String): IO[Response[IO]] =
    app.use(
      _.run(
        Request[IO](method, Uri.unsafeFromString(path))
          .withEntity(body)
          .putHeaders(
            Header.Raw(CorrelationId.Header, correlationId)
          )
      )
    )

  private def createListing(correlationId: String): IO[UUID] =
    val body = Json.obj(
      "sellerId"    -> UUID.randomUUID().asJson,
      "title"       -> "Record player".asJson,
      "description" -> "Works".asJson,
      "price"       -> BigDecimal("80.00").asJson,
      "currency"    -> "EUR".asJson
    )
    call(Method.POST, "/listings", body, correlationId).flatMap(_.as[ListingResponse]).map(_.id)

  private def command(id: UUID, name: String, order: UUID, correlationId: String): IO[Status] =
    call(Method.POST, s"/listings/$id/$name", ReservationRequest(order).asJson, correlationId).map(_.status)

  test("listing changes are published in order under the listing id; idempotent repeats publish nothing"):
    val (orderA, orderB) = (UUID.randomUUID(), UUID.randomUUID())
    for
      topic <- newTopic
      id    <- relaying(topic).surround {
        for
          id       <- createListing("corr-1")
          statuses <- List(
            command(id, "reserve", orderA, "corr-2"),
            command(id, "reserve", orderA, "corr-2"),
            command(id, "release", orderA, "corr-3"),
            command(id, "reserve", orderB, "corr-4"),
            command(id, "mark-sold", orderB, "corr-5"),
            command(id, "mark-sold", orderB, "corr-5")
          ).sequence
          _ = assert(statuses.forall(_ == Status.Ok), statuses)
          _ <- awaitPublished(List(id))
        yield id
      }
      received <- events(topic, Set(id))
    yield
      assertEquals(
        received.map(_.eventType),
        List("ListingCreated", "ListingReserved", "ListingReleased", "ListingReserved", "ListingSold")
      )
      assertEquals(received.map(_.correlationId), List("corr-1", "corr-2", "corr-3", "corr-4", "corr-5"))
      assert(received.forall(e => e.aggregateId == id && e.schemaVersion == 1))
      assertEquals(received.map(_.eventId).distinct.size, 5)
      assertEquals(received(3).payload.hcursor.get[UUID]("orderId"), Right(orderB))
      assertEquals(received(4).payload.hcursor.get[BigDecimal]("price"), Right(BigDecimal("80.00")))

  test("backlog and published counts are measured; records carry the correlation id as a header"):
    val metrics      = Metrics.unregistered()
    def backlogGauge = metrics.outboxBacklog.labelValues("outbox").get()
    for
      topic   <- newTopic
      ids     <- List("trace-1", "trace-2", "trace-3").traverse(createListing)
      backlog <- Outbox.backlog("outbox").transact(db())
      _       <- OutboxRelay.runInBackground(db(), kafkaConfig, outboxConfig(topic), IO.unit, metrics).surround {
        awaitPublished(ids) >>
          (IO.sleep(200.millis) >> IO(backlogGauge)).iterateUntil(_ == 0.0).timeout(15.seconds)
      }
      records <- TestKafka.readAll(bootstrap, topic).map(_.filter(r => ids.contains(UUID.fromString(r.key))))
    yield
      assert(backlog._1 >= 3 && backlog._2 >= 0.0, backlog)
      assert(metrics.outboxPublished.labelValues(topic).get() >= 3.0)
      assertEquals(
        records
          .map(r => r.headers(CorrelationId.Header.toString).map(_.as[String]))
          .sortBy(_.mkString), // one partition per listing
        List("trace-1", "trace-2", "trace-3").map(Some(_))
      )
      assertEquals(records.map(_.headers("event-type").map(_.as[String])), List.fill(3)(Some("ListingCreated")))

  test("while Kafka is down changes still commit; events go out once it is back"):
    for
      topic <- newTopic
      id    <- relaying(topic).surround {
        for
          warmUp <- createListing("warm-up") // the relay holds a live producer when Kafka freezes
          _      <- awaitPublished(List(warmUp))
          id     <- TestKafka.paused(kafka()).surround {
            for
              id     <- createListing("down-1")
              status <- command(id, "reserve", UUID.randomUUID(), "down-2")
              _ = assertEquals(status, Status.Ok)
              _       <- IO.sleep(6.seconds) // longer than the delivery timeout: at least one failed round
              pending <- unpublished(List(id))
              _ = assertEquals(pending, 2)
            yield id
          }
          _ <- awaitPublished(List(id), within = 2.minutes)
        yield id
      }
      received <- events(topic, Set(id))
    // an ack lost after a Kafka commit can republish a whole round; first occurrences must still be in order
    yield assertEquals(received.distinctBy(_.eventId).map(_.eventType), List("ListingCreated", "ListingReserved"))

  test("two relays in parallel publish every row exactly once and keep per-key order"):
    val aggregates = List.fill(20)(UUID.randomUUID())
    val total      = 400

    def insertAll: IO[Unit] =
      (0 until total).toList
        .grouped(10)
        .toList
        .traverse_ { chunk =>
          chunk
            .traverse_ { n =>
              Outbox.insert(
                "outbox",
                EventEnvelope(
                  UUID.randomUUID(),
                  "Test",
                  1,
                  aggregates(n % aggregates.size),
                  Instant.now(),
                  "parallel",
                  Json.obj("n" -> n.asJson)
                )
              )
            }
            .transact(db())
        }

    def drain(r: OutboxRelay): IO[Int] =
      r.publishOnce.flatMap { n =>
        unpublished(aggregates).flatMap { left =>
          if left == 0 then IO.pure(n) else IO.sleep(5.millis).whenA(n == 0) >> drain(r).map(_ + n)
        }
      }

    for
      topic <- newTopic
      config = outboxConfig(topic, batchSize = 25)
      _      <- insertAll
      counts <- (
        OutboxRelay(db(), kafkaConfig, config),
        OutboxRelay(db(), kafkaConfig, outboxConfig(topic, batchSize = 25))
      ).tupled.use((r1, r2) => (drain(r1), drain(r2)).parTupled)
      received <- events(topic, aggregates.toSet)
    yield
      assertEquals(counts._1 + counts._2, total, s"published per relay: $counts")
      assertEquals(received.size, total)
      assertEquals(received.map(_.eventId).distinct.size, total)
      received.groupBy(_.aggregateId).values.foreach { perKey =>
        val ns = perKey.map(_.payload.hcursor.get[Int]("n").toOption.get)
        assertEquals(ns, ns.sorted)
      }
