package resalemarket.orders.saga

import cats.effect.std.Random
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.*
import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.*
import org.typelevel.log4cats.LoggerFactory
import org.typelevel.log4cats.slf4j.Slf4jFactory
import resalemarket.common.CorrelationId
import resalemarket.common.testkit.TestPostgres
import resalemarket.listings.ListingService
import resalemarket.listings.domain.{ListingCommand, ListingStatus, NewListing}
import resalemarket.listings.http.ListingRoutes
import resalemarket.orders.OrderService
import resalemarket.orders.clients.{ClientConfig, ListingsClient, PaymentsClient}
import resalemarket.orders.domain.OrderStatus.*
import resalemarket.orders.http.OrderJson.*
import resalemarket.orders.http.OrderRoutes
import resalemarket.payments.{Behaviour, PaymentStatus, PaymentsMock}

import java.util.UUID
import scala.concurrent.duration.*

/** Orders against the real Listings and payments-mock services over HTTP, with PostgreSQL in Testcontainers. */
class CheckoutSagaIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 2.minutes

  given LoggerFactory[IO] = Slf4jFactory.create[IO]
  given CorrelationId     = CorrelationId.parse("test").get

  final case class Env(
      listingsXa: Transactor[IO],
      ordersXa: Transactor[IO],
      listingsUrl: String,
      paymentsUrl: String,
      payments: PaymentsMock,
      client: Client[IO]
  )

  private def serve(routes: HttpRoutes[IO]): Resource[IO, String] =
    EmberServerBuilder
      .default[IO]
      .withHost(ipv4"127.0.0.1")
      .withPort(port"0")
      .withHttpApp(routes.orNotFound)
      .withShutdownTimeout(1.second)
      .build
      .map(s => s"http://127.0.0.1:${s.address.getPort}")

  private val env = ResourceSuiteLocalFixture(
    "env",
    for
      pg          <- TestPostgres.container
      listingsXa  <- TestPostgres.migratedOn(pg, "listings")
      ordersXa    <- TestPostgres.migratedOn(pg, "orders")
      payments    <- PaymentsMock.create(Behaviour.reliable).toResource
      listings    <- serve(ListingRoutes(ListingService(listingsXa)))
      paymentsUrl <- serve(payments.routes)
      client      <- EmberClientBuilder.default[IO].build
    yield Env(listingsXa, ordersXa, listings, paymentsUrl, payments, client)
  )
  override def munitFixtures = List(env)

  private val fastSaga =
    SagaConfig(
      20.millis,
      batchSize = 20,
      concurrency = 8,
      lease = 10.seconds,
      retryInitial = 50.millis,
      retryMax = 300.millis,
      drainTimeout = 1.second
    )

  /** A running saga worker; `paymentTimeout` is how long it waits for a charge response. */
  private def worker(config: SagaConfig = fastSaga, paymentTimeout: FiniteDuration = 1.second): Resource[IO, Unit] =
    val e = env()
    for
      random <- Random.scalaUtilRandom[IO].toResource
      listings = ListingsClient(e.client, ClientConfig(e.listingsUrl, 2.seconds, maxAttempts = 2), random)
      payments = PaymentsClient(e.client, ClientConfig(e.paymentsUrl, paymentTimeout, maxAttempts = 2), random)
      w <- SagaWorker(e.ordersXa, listings, payments, config, "outbox").toResource
      _ <- SagaWorker.runInBackground(w, config, IO.unit)
    yield ()

  private def orders: HttpApp[IO]       = OrderRoutes(OrderService(env().ordersXa)).orNotFound
  private def listingService            = ListingService(env().listingsXa)
  private def setPayments(b: Behaviour) = env().payments.setBehaviour(b)

  private def newListing: IO[UUID] =
    listingService
      .create(NewListing(UUID.randomUUID(), "Camera", "Film camera", BigDecimal("149.50"), "EUR"))
      .map(_.id)

  private def listingStatus(id: UUID): IO[ListingStatus] =
    listingService.get(id).map(_.toOption.get.state.status)

  private def checkout(listingId: UUID, buyerId: UUID, key: String): IO[Response[IO]] =
    orders.run(
      Request[IO](Method.POST, uri"/checkout")
        .withEntity(CheckoutBody(listingId, buyerId).asJson)
        .putHeaders(Header.Raw(OrderRoutes.IdempotencyKey, key))
    )

  private def placeOrder(listingId: UUID): IO[OrderResponse] =
    checkout(listingId, UUID.randomUUID(), UUID.randomUUID().toString).flatMap { r =>
      IO(assertEquals(r.status, Status.Accepted)) >> r.as[OrderResponse]
    }

  private def fetch(id: UUID): IO[OrderResponse] =
    orders.run(Request[IO](Method.GET, Uri.unsafeFromString(s"/orders/$id"))).flatMap(_.as[OrderResponse])

  private def await[A](probe: IO[A], within: FiniteDuration = 30.seconds)(done: A => Boolean): IO[A] =
    def loop: IO[A] = probe.flatMap(a => if done(a) then IO.pure(a) else IO.sleep(50.millis) >> loop)
    loop.timeout(within)

  /** The final status, after the saga has nothing left to do (including releasing the listing). */
  private def settled(id: UUID): IO[OrderResponse] =
    await(fetch(id))(o => o.sagaStep.toString == "DONE")

  private def events(orderId: UUID): IO[List[String]] =
    sql"select event_type from outbox where aggregate_id = $orderId order by seq"
      .query[String]
      .to[List]
      .transact(env().ordersXa)

  override def beforeEach(context: BeforeEach): Unit =
    setPayments(Behaviour.reliable).unsafeRunSync()(using cats.effect.unsafe.implicits.global)

  test("happy path: 202 at once, then CONFIRMED with the listing's price; listing SOLD"):
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(latency = 2.seconds))
      _       <- fetch(UUID.randomUUID()).attempt // warm up the pool so the timing below measures the request alone
      result  <- worker(paymentTimeout = 5.seconds).surround {
        for
          (took, r) <- checkout(listing, UUID.randomUUID(), "happy-1").timed
          created   <- r.as[OrderResponse]
          _ = assertEquals(r.status, Status.Accepted)
          _ = assert(took < 1.second, s"checkout took $took; it must not wait for the saga")
          _ = assertEquals(created.status, PENDING)
          _ = assertEquals(r.headers.get[headers.Location].map(_.uri.renderString), Some(s"/orders/${created.id}"))
          done <- settled(created.id)
        yield done
      }
      status <- listingStatus(listing)
      evts   <- events(result.id)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals((result.amount, result.currency), (Some(BigDecimal("149.50")), Some("EUR")))
      assertEquals(status, ListingStatus.SOLD)
      assertEquals(evts, List("OrderCreated", "OrderConfirmed"))

  test("payment declined: CANCELLED and the listing is released"):
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(failureRate = 1.0))
      result  <- worker().surround(placeOrder(listing).flatMap(o => settled(o.id)))
      status  <- listingStatus(listing)
      evts    <- events(result.id)
    yield
      assertEquals(result.status, CANCELLED)
      assertEquals(status, ListingStatus.AVAILABLE)
      assertEquals(evts, List("OrderCreated", "OrderCancelled"))

  test("listing already reserved by another order: REJECTED, nothing charged"):
    for
      listing <- newListing
      _       <- listingService.execute(listing, ListingCommand.Reserve(UUID.randomUUID()))
      result  <- worker().surround(placeOrder(listing).flatMap(o => settled(o.id)))
      charges <- env().payments.requestCount(result.id.toString)
      evts    <- events(result.id)
    yield
      assertEquals(result.status, REJECTED)
      assertEquals(charges, 0)
      assertEquals(evts, List("OrderCreated", "OrderRejected"))

  test("repeating a checkout with the same Idempotency-Key returns the same order and charges once"):
    val buyer = UUID.randomUUID()
    for
      listing <- newListing
      result  <- worker().surround {
        for
          responses <- List.fill(5)(checkout(listing, buyer, "same-key")).parSequence
          ids       <- responses.traverse(_.as[OrderResponse].map(_.id))
          _ = assert(responses.forall(_.status == Status.Accepted))
          _ = assertEquals(ids.distinct.size, 1)
          done  <- settled(ids.head)
          again <- checkout(listing, buyer, "same-key").flatMap(_.as[OrderResponse])
          _ = assertEquals(again.id, done.id)
        yield done
      }
      charges <- env().payments.requestCount(result.id.toString)
      evts    <- events(result.id)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals(charges, 1)
      assertEquals(evts, List("OrderCreated", "OrderConfirmed"))

  test("reusing an Idempotency-Key with a different body is 422"):
    for
      listing <- newListing
      first   <- checkout(listing, UUID.randomUUID(), "reused-key")
      second  <- checkout(listing, UUID.randomUUID(), "reused-key")
      missing <- orders.run(Request[IO](Method.POST, uri"/checkout").withEntity(CheckoutBody(listing, listing).asJson))
    yield
      assertEquals(first.status, Status.Accepted)
      assertEquals(second.status, Status.UnprocessableContent)
      assertEquals(missing.status, Status.BadRequest)

  test("payment times out but the charge went through: looked up, CONFIRMED, listing SOLD"):
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(timeoutRate = 1.0, hangFor = 5.seconds))
      result  <- worker().surround(placeOrder(listing).flatMap(o => settled(o.id)))
      status  <- listingStatus(listing)
      evts    <- events(result.id)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals(status, ListingStatus.SOLD)
      assertEquals(evts, List("OrderCreated", "OrderConfirmed"))

  test("payment times out and the charge never happened: CANCELLED, listing released"):
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(timeoutRate = 1.0, timeoutCharges = false, hangFor = 5.seconds))
      result  <- worker().surround(placeOrder(listing).flatMap(o => settled(o.id)))
      status  <- listingStatus(listing)
    yield
      assertEquals(result.status, CANCELLED)
      assertEquals(status, ListingStatus.AVAILABLE)

  test("a charge slower than the saga's timeout is looked up as PROCESSING and waited for, never cancelled"):
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(latency = 3.seconds))
      result  <- worker(paymentTimeout = 1.second).surround(placeOrder(listing).flatMap(o => settled(o.id)))
      status  <- listingStatus(listing)
      evts    <- events(result.id)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals(status, ListingStatus.SOLD)
      assertEquals(evts, List("OrderCreated", "OrderPaymentUnknown", "OrderConfirmed"))

  test("payment status unreachable: PAYMENT_UNKNOWN keeps the reservation until the provider answers"):
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(timeoutRate = 1.0, hangFor = 5.seconds))
      result  <- worker().surround {
        for
          order <- placeOrder(listing)
          // the charge is recorded and its response is hanging: take the provider down before the lookup
          _     <- await(env().payments.find(order.id.toString))(_.exists(_.status == PaymentStatus.SUCCEEDED))
          _     <- env().payments.updateBehaviour(_.copy(unavailable = true))
          _     <- await(fetch(order.id))(_.status == PAYMENT_UNKNOWN)
          _     <- IO.sleep(2.seconds) // several re-checks fail meanwhile
          still <- fetch(order.id)
          held  <- listingStatus(listing)
          _ = assertEquals((still.status, held), (PAYMENT_UNKNOWN, ListingStatus.RESERVED))
          _ = assert(still.lastError.isDefined)
          _    <- setPayments(Behaviour.reliable)
          done <- settled(order.id)
        yield done
      }
      status <- listingStatus(listing)
      evts   <- events(result.id)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals(status, ListingStatus.SOLD)
      assertEquals(evts, List("OrderCreated", "OrderPaymentUnknown", "OrderConfirmed"))

  test("a worker crashing after the charge but before saving it: another worker finishes without charging twice"):
    val shortLease = fastSaga.copy(lease = 1.second)
    for
      listing <- newListing
      // the provider records the charge and never answers; the first worker waits far beyond its lease
      _     <- setPayments(Behaviour.reliable.copy(timeoutRate = 1.0, hangFor = 1.minute))
      order <- worker(shortLease, paymentTimeout = 1.minute).surround {
        placeOrder(listing).flatTap(o =>
          await(env().payments.find(o.id.toString))(_.exists(_.status == PaymentStatus.SUCCEEDED))
        )
      } // released here: the worker dies mid-step, as in a crash
      afterCrash <- fetch(order.id)
      _ = assertEquals((afterCrash.status, afterCrash.sagaStep.toString), (PENDING, "CHARGE"))
      _       <- setPayments(Behaviour.reliable)
      result  <- worker(shortLease).surround(settled(order.id))
      status  <- listingStatus(listing)
      payment <- env().payments.find(order.id.toString)
      evts    <- events(order.id)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals(status, ListingStatus.SOLD)
      assertEquals(payment.map(_.status), Some(PaymentStatus.SUCCEEDED))
      assertEquals(evts, List("OrderCreated", "OrderConfirmed"))

  test("a worker shutting down saves the step in flight and releases the lease: another worker continues at once"):
    val longLease = fastSaga.copy(lease = 1.minute, drainTimeout = 10.seconds)
    for
      listing <- newListing
      _       <- setPayments(Behaviour.reliable.copy(latency = 500.millis))
      order   <- worker(longLease).surround {
        placeOrder(listing).flatTap(o => await(fetch(o.id))(_.sagaStep.toString == "CHARGE"))
      } // released while the charge is in flight
      handedOver <- fetch(order.id)
      _ = assertEquals((handedOver.status, handedOver.sagaStep.toString), (PENDING, "MARK_SOLD"))
      _      <- setPayments(Behaviour.reliable)
      result <- worker(longLease).surround(settled(order.id)).timeout(10.seconds) // far less than the lease
      status <- listingStatus(listing)
    yield
      assertEquals(result.status, CONFIRMED)
      assertEquals(status, ListingStatus.SOLD)
