package resalemarket.listings.reconciliation

import cats.effect.IO
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import io.circe.Json
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.typelevel.log4cats.noop.NoOpLogger
import resalemarket.common.CorrelationId
import resalemarket.common.consumer.PermanentFailure
import resalemarket.common.events.EventEnvelope
import resalemarket.common.testkit.TestPostgres
import resalemarket.listings.ListingService
import resalemarket.listings.consumer.OrderViewProjection
import resalemarket.listings.db.OrderViewSql
import resalemarket.listings.domain.*
import resalemarket.listings.domain.OrderStatus.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*

class ReconciliationIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 2.minutes

  private val db             = ResourceSuiteLocalFixture("listings-db", TestPostgres.migrated("listings"))
  override def munitFixtures = List(db)

  private given CorrelationId = CorrelationId.parse("reconciliation-test").get

  private val StuckAfter = 5.minutes

  private def service = ListingService(db())

  private def job(batchSize: Int = 200) =
    Reconciliation(db(), service, ReconciliationConfig(1.minute, StuckAfter, batchSize), NoOpLogger[IO])

  private def clean = sql"delete from outbox; delete from order_view; delete from listings".update.run.transact(db())

  /** A listing reserved by `order`, `age` ago. */
  private def reserved(order: UUID, age: FiniteDuration = 1.hour): IO[UUID] =
    for
      seller  <- IO.randomUUID
      listing <- service.create(NewListing(seller, "Lamp", "A lamp", BigDecimal(25), "EUR"))
      result  <- service.execute(listing.id, ListingCommand.Reserve(order))
      _ = assert(result.isRight, result)
      _ <-
        sql"update listings set updated_at = now() - make_interval(secs => ${age.toSeconds.toDouble}) where id = ${listing.id}".update.run
          .transact(db())
    yield listing.id

  private val TypeOf = Map(
    PENDING         -> "OrderCreated",
    PAYMENT_UNKNOWN -> "OrderPaymentUnknown",
    CONFIRMED       -> "OrderConfirmed",
    CANCELLED       -> "OrderCancelled",
    REJECTED        -> "OrderRejected"
  )

  private def orderEvent(order: UUID, listing: UUID, status: OrderStatus, version: Int = 1, eventType: String = "") =
    IO.randomUUID.map { id =>
      val tpe = if eventType.nonEmpty then eventType else TypeOf(status)
      EventEnvelope(
        id,
        tpe,
        version,
        order,
        Instant.now(),
        s"checkout-$order",
        Json.obj("orderId" -> order.asJson, "listingId" -> listing.asJson, "status" -> status.toString.asJson)
      )
    }

  private def project(order: UUID, listing: UUID, status: OrderStatus): IO[Unit] =
    orderEvent(order, listing, status).flatMap(OrderViewProjection.handle(_).transact(db()))

  private def statusOf(listing: UUID): IO[ListingStatus] =
    service.get(listing).map(_.fold(e => fail(e.toString), _.state.status))

  private def releasedEvents(listing: UUID): IO[List[String]] =
    sql"select correlation_id from outbox where aggregate_id = $listing and event_type = 'ListingReleased'"
      .query[String]
      .to[List]
      .transact(db())

  test("verdict: only a CANCELLED or REJECTED order releases; anything else keeps the reservation"):
    def v(s: Option[OrderStatus]) = Verdict.of(s.map(OrderView(UUID.randomUUID, UUID.randomUUID, _, "c")))
    assertEquals(v(Some(CANCELLED)), Verdict.Release)
    assertEquals(v(Some(REJECTED)), Verdict.Release)
    assertEquals(v(Some(PENDING)), Verdict.KeepInProgress(PENDING))
    assertEquals(v(Some(PAYMENT_UNKNOWN)), Verdict.KeepInProgress(PAYMENT_UNKNOWN))
    assert(v(Some(CONFIRMED)).isInstanceOf[Verdict.Anomaly])
    assert(v(None).isInstanceOf[Verdict.Anomaly])

  test("a stuck reservation whose order was cancelled or rejected is released"):
    for
      _                     <- clean
      (cancelled, rejected) <- (IO.randomUUID, IO.randomUUID).tupled
      l1                    <- reserved(cancelled)
      l2                    <- reserved(rejected)
      _                     <- project(cancelled, l1, CANCELLED) >> project(rejected, l2, REJECTED)
      report                <- job().runOnce
      statuses              <- List(l1, l2).traverse(statusOf)
      events                <- releasedEvents(l1)
    yield
      assertEquals(report, Report(released = 2))
      assertEquals(statuses, List(ListingStatus.AVAILABLE, ListingStatus.AVAILABLE))
      assertEquals(events, List(s"checkout-$cancelled"), "released with the order's correlation id")

  test("a reservation whose order is PENDING or PAYMENT_UNKNOWN is not released"):
    for
      _                  <- clean
      (pending, unknown) <- (IO.randomUUID, IO.randomUUID).tupled
      l1                 <- reserved(pending)
      l2                 <- reserved(unknown)
      _                  <- project(pending, l1, PENDING) >> project(unknown, l2, PAYMENT_UNKNOWN)
      report             <- job().runOnce
      statuses           <- List(l1, l2).traverse(statusOf)
    yield
      assertEquals(report, Report(inProgress = 2))
      assertEquals(statuses, List(ListingStatus.RESERVED, ListingStatus.RESERVED))

  test("a reservation whose order is missing from the view is not released, and an anomaly is recorded"):
    for
      _        <- clean
      missing  <- IO.randomUUID
      l1       <- reserved(missing)
      report   <- job().runOnce
      status   <- statusOf(l1)
      released <- releasedEvents(l1)
    yield
      assertEquals(report, Report(anomalies = 1))
      assertEquals(status, ListingStatus.RESERVED)
      assertEquals(released, Nil)

  test("a CONFIRMED order with its listing still RESERVED is an anomaly, not a release"):
    for
      _         <- clean
      confirmed <- IO.randomUUID
      l1        <- reserved(confirmed)
      _         <- project(confirmed, l1, CONFIRMED)
      report    <- job().runOnce
      status    <- statusOf(l1)
    yield
      assertEquals(report, Report(anomalies = 1))
      assertEquals(status, ListingStatus.RESERVED)

  test("reservations younger than stuck-after are left alone, even with a cancelled order"):
    for
      _      <- clean
      order  <- IO.randomUUID
      l1     <- reserved(order, age = 1.minute)
      _      <- project(order, l1, CANCELLED)
      report <- job().runOnce
      status <- statusOf(l1)
    yield
      assertEquals(report, Report())
      assertEquals(status, ListingStatus.RESERVED)

  test("pages through more stuck reservations than one batch, anomalies included"):
    for
      _        <- clean
      orders   <- IO.randomUUID.replicateA(7)
      listings <- orders.traverse(reserved(_))
      // the 2 oldest have no order in the view, so they come back in every run and must not starve the rest
      _         <- orders.zip(listings).drop(2).traverse_((o, l) => project(o, l, CANCELLED))
      report    <- job(batchSize = 2).runOnce
      available <- listings.traverse(statusOf).map(_.count(_ == ListingStatus.AVAILABLE))
    yield
      assertEquals(report, Report(released = 5, anomalies = 2))
      assertEquals(available, 5)

  test("parallel reconciliation runs release each listing once"):
    for
      _        <- clean
      orders   <- IO.randomUUID.replicateA(20)
      listings <- orders.traverse(reserved(_))
      _        <- orders.zip(listings).traverse_((o, l) => project(o, l, CANCELLED))
      reports  <- List.fill(4)(job().runOnce).parSequence
      events   <- listings.traverse(releasedEvents)
    yield
      assertEquals(reports.map(_.released).sum, 20)
      assertEquals(events.map(_.size), List.fill(20)(1))

  test("the view never moves an order back: a late or replayed event is ignored"):
    for
      order   <- IO.randomUUID
      listing <- IO.randomUUID
      _       <- project(order, listing, PENDING) >> project(order, listing, PAYMENT_UNKNOWN)
      unknown <- OrderViewSql.find(order).transact(db())
      _ <- project(order, listing, CANCELLED) >> project(order, listing, PENDING) >> project(order, listing, CONFIRMED)
      view <- OrderViewSql.find(order).transact(db())
    yield
      assertEquals(unknown.map(_.status), Some(PAYMENT_UNKNOWN))
      assertEquals(view.map(_.status), Some(CANCELLED))

  test("unknown event types are skipped; an unsupported schema version is a permanent failure"):
    for
      order   <- IO.randomUUID
      listing <- IO.randomUUID
      other   <- orderEvent(order, listing, CANCELLED, eventType = "OrderShipped")
      _       <- OrderViewProjection.handle(other).transact(db())
      skipped <- OrderViewSql.find(order).transact(db())
      future  <- orderEvent(order, listing, CANCELLED, version = 2)
      outcome <- OrderViewProjection.handle(future).transact(db()).attempt
    yield
      assertEquals(skipped, None)
      assert(outcome.left.exists(_.isInstanceOf[PermanentFailure]), outcome)
