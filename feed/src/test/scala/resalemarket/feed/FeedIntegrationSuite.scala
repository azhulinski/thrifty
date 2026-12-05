package resalemarket.feed

import cats.effect.IO
import cats.syntax.all.*
import fs2.kafka.*
import io.circe.Json
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.circe.*
import org.http4s.implicits.*
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import resalemarket.common.consumer.{ConsumerConfig, EventConsumer, PermanentFailure}
import resalemarket.common.events.EventEnvelope
import resalemarket.common.outbox.KafkaConfig
import resalemarket.common.testkit.TestKafka
import resalemarket.feed.db.{FeedRepository, FollowsRepository}
import resalemarket.feed.http.FeedRoutes
import resalemarket.feed.testkit.TestDynamoDb

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

class FeedIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 4.minutes

  given LoggerFactory[IO] = Slf4jFactory.create[IO]

  private val dynamo         = ResourceSuiteLocalFixture("dynamodb", TestDynamoDb.withTables)
  private val kafka          = ResourceSuiteLocalFixture("kafka", TestKafka.container)
  override def munitFixtures = List(dynamo, kafka)

  private def follows(pageSize: Int = 1000) =
    FollowsRepository(dynamo()._1, dynamo()._2.followsTable, pageSize)
  private def feed       = FeedRepository(dynamo()._1, dynamo()._2.feedTable)
  private def projection = FeedProjection(follows(), feed, 30.days)
  private def app        = FeedRoutes(follows(), feed).orNotFound

  private def uuid = IO.randomUUID

  private def follow(user: UUID, seller: UUID): IO[Status] =
    app.run(Request[IO](Method.POST, uri"/users" / user.toString / "follows" / seller.toString)).map(_.status)

  private def unfollow(user: UUID, seller: UUID): IO[Status] =
    app.run(Request[IO](Method.DELETE, uri"/users" / user.toString / "follows" / seller.toString)).map(_.status)

  private def getFeed(user: UUID, query: String): IO[(Status, Json)] =
    app
      .run(Request[IO](Method.GET, Uri.unsafeFromString(s"/users/$user/feed$query")))
      .flatMap(r => r.as[Json].map(r.status -> _))

  private def items(user: UUID, query: String = ""): IO[List[Json]] =
    getFeed(user, query).map(_._2.hcursor.downField("items").as[List[Json]].getOrElse(Nil))

  private def str(j: Json, field: String) = j.hcursor.get[String](field).toOption

  private def listingEvent(
      eventType: String,
      seller: UUID,
      title: Option[String] = Some("Lamp"),
      at: Instant = Instant.now(),
      version: Int = 1
  ): IO[EventEnvelope] =
    (uuid, uuid).mapN { (eventId, listing) =>
      val payload = Json.obj(
        "listingId" -> listing.asJson,
        "sellerId"  -> seller.asJson,
        "title"     -> title.asJson,
        "price"     -> 25.asJson,
        "currency"  -> "EUR".asJson
      )
      EventEnvelope(eventId, eventType, version, listing, at, "feed-test", payload.dropNullValues)
    }

  private def eventually(what: String)(check: IO[Boolean]): IO[Unit] =
    (check, IO.sleep(200.millis)).tupled
      .map(_._1)
      .iterateUntil(identity)
      .void
      .timeoutTo(60.seconds, IO.raiseError(AssertionError(s"timed out waiting for $what")))

  /** A consumer of a fresh topic running the real projection for the duration of `body`. */
  private def withConsumer[A](body: String => IO[A]): IO[A] =
    uuid.flatMap { id =>
      val topic  = s"listing-events-$id"
      val config = ConsumerConfig(s"feed-$id", topic, s"$topic.dlq", 3, 50.millis, 200.millis, 200.millis)
      TestKafka.createTopic(bootstrap, topic) >> TestKafka.createTopic(bootstrap, s"$topic.dlq") >>
        EventConsumer
          .runInBackground(KafkaConfig(bootstrap, 10.seconds), config, projection, IO.unit, DynamoDb.failureKind)
          .use(_ => body(topic))
    }

  private def bootstrap = kafka().getBootstrapServers

  private def publish(topic: String, events: List[EventEnvelope]): IO[Unit] =
    KafkaProducer
      .resource(ProducerSettings[IO, String, String].withBootstrapServers(bootstrap))
      .use { p =>
        p.produce(ProducerRecords(events.map(e => ProducerRecord(topic, e.aggregateId.toString, e.asJson.noSpaces))))
          .flatten
          .void
      }

  test("a followed seller's new listing appears in the follower's feed, and nobody else's"):
    withConsumer { topic =>
      for
        (seller, follower, stranger) <- (uuid, uuid, uuid).tupled
        status                       <- follow(follower, seller)
        created                      <- listingEvent("ListingCreated", seller, Some("Vintage lamp"))
        _                            <- publish(topic, List(created))
        _                            <- eventually("the follower's feed")(items(follower).map(_.nonEmpty))
        feedItems                    <- items(follower)
        strangerItems                <- items(stranger)
      yield
        assertEquals(status, Status.NoContent)
        assertEquals(feedItems.map(str(_, "title")), List(Some("Vintage lamp")))
        assertEquals(feedItems.map(str(_, "kind")), List(Some("NEW_LISTING")))
        assertEquals(feedItems.map(str(_, "listingId")), List(Some(created.aggregateId.toString)))
        assertEquals(strangerItems, Nil)
    }

  test("processing the same event twice creates no duplicate feed items"):
    withConsumer { topic =>
      for
        (seller, follower) <- (uuid, uuid).tupled
        _                  <- follow(follower, seller)
        created            <- listingEvent("ListingCreated", seller)
        sold               <- listingEvent("ListingSold", seller, at = created.occurredAt.plusSeconds(60))
        _                  <- publish(topic, List(created, created, sold, created))
        _                  <- eventually("both events")(items(follower).map(_.size >= 2))
        _                  <- IO.sleep(2.seconds)
        feedItems          <- items(follower)
      yield assertEquals(
        feedItems.flatMap(str(_, "eventId")),
        List(sold.eventId.toString, created.eventId.toString)
      )
    }

  test("fan-out reaches every follower, across follower pages and write batches"):
    for
      seller    <- uuid
      followers <- uuid.replicateA(60)
      _         <- followers.traverse_(follow(_, seller))
      created   <- listingEvent("ListingCreated", seller)
      // pages of 7 followers, written in batches of up to 25
      _      <- FeedProjection(follows(pageSize = 7), feed, 30.days)(created)
      counts <- followers.traverse(items(_).map(_.size))
    yield assertEquals(counts, List.fill(60)(1))

  test("a sale shows as SOLD; a ListingSold from before titles were added still works"):
    for
      (seller, follower) <- (uuid, uuid).tupled
      _                  <- follow(follower, seller)
      sold               <- listingEvent("ListingSold", seller, title = None)
      _                  <- projection(sold)
      feedItems          <- items(follower)
    yield
      assertEquals(feedItems.map(str(_, "kind")), List(Some("SOLD")))
      assertEquals(feedItems.map(str(_, "title")), List(None))

  test("events that are not shown in feeds are skipped; an unsupported schema version is a permanent failure"):
    for
      (seller, follower) <- (uuid, uuid).tupled
      _                  <- follow(follower, seller)
      reserved           <- listingEvent("ListingReserved", seller)
      _                  <- projection(reserved)
      afterReserved      <- items(follower)
      future             <- listingEvent("ListingCreated", seller, version = 2)
      outcome            <- projection(future).attempt
    yield
      assertEquals(afterReserved, Nil)
      assert(outcome.left.exists(_.isInstanceOf[PermanentFailure]), outcome)

  test("the feed is newest first and pages with the cursor, without gaps or repeats"):
    val start = Instant.parse("2026-12-01T10:00:00Z")
    for
      (seller, follower) <- (uuid, uuid).tupled
      _                  <- follow(follower, seller)
      // include whole seconds and fractions: they must still sort by time
      events <- List(0L, 500L, 1000L, 1001L, 60000L, 60000L, 3600000L).traverse(ms =>
        listingEvent("ListingCreated", seller, at = start.plusMillis(ms))
      )
      _     <- events.traverse_(projection)
      first <- getFeed(follower, "?limit=3")
      cursor1 = first._2.hcursor.get[String]("nextCursor").toOption
      second <- getFeed(follower, s"?limit=3&cursor=${cursor1.mkString}")
      cursor2 = second._2.hcursor.get[String]("nextCursor").toOption
      third <- getFeed(follower, s"?limit=3&cursor=${cursor2.mkString}")
      pages = List(first, second, third).map(_._2.hcursor.downField("items").as[List[Json]].getOrElse(Nil))
    yield
      assertEquals(pages.map(_.size), List(3, 3, 1))
      assertEquals(third._2.hcursor.get[Option[String]]("nextCursor"), Right(None))
      val expected = events.sortBy(e => (e.occurredAt, e.eventId.toString)).reverse.map(_.eventId.toString)
      assertEquals(pages.flatten.flatMap(str(_, "eventId")), expected)

  test("follow and unfollow are idempotent; after unfollowing, new listings no longer arrive"):
    for
      (seller, follower) <- (uuid, uuid).tupled
      statuses           <- List(follow(follower, seller), follow(follower, seller)).sequence
      first              <- listingEvent("ListingCreated", seller)
      _                  <- projection(first)
      unfollowed         <- List(unfollow(follower, seller), unfollow(follower, seller)).sequence
      second             <- listingEvent("ListingCreated", seller)
      _                  <- projection(second)
      feedItems          <- items(follower)
    yield
      assertEquals(statuses, List(Status.NoContent, Status.NoContent))
      assertEquals(unfollowed, List(Status.NoContent, Status.NoContent))
      assertEquals(feedItems.flatMap(str(_, "eventId")), List(first.eventId.toString))

  test("bad requests: following yourself, an invalid limit or cursor"):
    for
      user        <- uuid
      self        <- follow(user, user)
      badLimit    <- getFeed(user, "?limit=0")
      badCursor   <- getFeed(user, "?cursor=bm90LWEta2V5")
      forgedOther <- getFeed(user, "?cursor=!!!")
    yield
      assertEquals(self, Status.BadRequest)
      assertEquals(badLimit._1, Status.BadRequest)
      assertEquals(badCursor._1, Status.BadRequest)
      assertEquals(forgedOther._1, Status.BadRequest)
