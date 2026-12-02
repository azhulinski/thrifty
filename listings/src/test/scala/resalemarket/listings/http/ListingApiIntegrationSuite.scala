package resalemarket.listings.http

import cats.effect.IO
import cats.syntax.all.*
import doobie.implicits.*
import io.circe.Json
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.implicits.*
import resalemarket.common.testkit.TestPostgres
import resalemarket.listings.ListingService
import resalemarket.listings.db.ListingSql
import resalemarket.listings.domain.{ListingStatus, NewListing}
import resalemarket.listings.http.ListingJson.*

import java.util.UUID
import scala.concurrent.duration.*

class ListingApiIntegrationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 3.minutes

  private val db             = ResourceSuiteLocalFixture("listings-db", TestPostgres.migrated("listings"))
  override def munitFixtures = List(db)

  private def app: HttpApp[IO] = ListingRoutes(ListingService(db())).orNotFound

  private def call(method: Method, path: String, body: Option[Json] = None): IO[Response[IO]] =
    val req = Request[IO](method, Uri.unsafeFromString(path))
    app.run(body.fold(req)(req.withEntity(_)))

  private def listingJson(seller: UUID = UUID.randomUUID()): Json = Json.obj(
    "sellerId"    -> seller.asJson,
    "title"       -> "Leather boots".asJson,
    "description" -> "Size 42".asJson,
    "price"       -> BigDecimal("120.00").asJson,
    "currency"    -> "EUR".asJson
  )

  private def create(seller: UUID = UUID.randomUUID()): IO[ListingResponse] =
    call(Method.POST, "/listings", Some(listingJson(seller))).flatMap { r =>
      IO(assertEquals(r.status, Status.Created)) >> r.as[ListingResponse]
    }

  private def command(id: UUID, name: String, order: UUID): IO[Response[IO]] =
    call(Method.POST, s"/listings/$id/$name", Some(ReservationRequest(order).asJson))

  private def fetch(id: UUID): IO[ListingResponse] =
    call(Method.GET, s"/listings/$id").flatMap(_.as[ListingResponse])

  private def problemType(r: Response[IO]): IO[String] =
    r.as[Json].map(_.hcursor.get[String]("type").getOrElse(""))

  test("create, then read back"):
    for
      created <- create()
      read    <- fetch(created.id)
    yield
      assertEquals(read, created)
      assertEquals(read.status, ListingStatus.AVAILABLE)
      assertEquals(read.price, BigDecimal("120.00"))

  test("invalid input is a 400 problem listing every error"):
    val bad = listingJson().deepMerge(Json.obj("title" -> "".asJson, "currency" -> "EURO".asJson))
    for
      r    <- call(Method.POST, "/listings", Some(bad))
      body <- r.as[Json]
    yield
      assertEquals(r.status, Status.BadRequest)
      assertEquals(
        r.contentType.map(c => s"${c.mediaType.mainType}/${c.mediaType.subType}"),
        Some("application/problem+json")
      )
      assertEquals(body.hcursor.get[String]("type"), Right("/problems/validation-error"))
      assertEquals(body.hcursor.get[List[String]]("errors").map(_.size), Right(2))

  test("malformed JSON is a 400 problem"):
    call(Method.POST, "/listings", Some(Json.obj("sellerId" -> "nope".asJson))).flatMap { r =>
      problemType(r).map { t =>
        assertEquals(r.status, Status.BadRequest)
        assertEquals(t, "/problems/malformed-request")
      }
    }

  test("unknown listing is a 404 problem"):
    for
      get     <- call(Method.GET, s"/listings/${UUID.randomUUID()}")
      reserve <- command(UUID.randomUUID(), "reserve", UUID.randomUUID())
    yield
      assertEquals(get.status, Status.NotFound)
      assertEquals(reserve.status, Status.NotFound)

  test("100 concurrent reserves with different orders: exactly one wins, 99 get 409"):
    (1 to 5).toList.traverse_ { _ =>
      for
        listing <- create()
        orders = List.fill(100)(UUID.randomUUID())
        responses <- orders.parTraverse(o => command(listing.id, "reserve", o).map(o -> _.status))
        winners = responses.collect { case (o, Status.Ok) => o }
        stored <- fetch(listing.id)
      yield
        assertEquals(winners.size, 1)
        assertEquals(responses.count(_._2 == Status.Conflict), 99)
        assertEquals(stored.status, ListingStatus.RESERVED)
        assertEquals(stored.reservedByOrder, winners.headOption)
        assertEquals(stored.version, 1L)
    }

  test("reserve returns price and currency"):
    for
      listing  <- create()
      response <- command(listing.id, "reserve", UUID.randomUUID())
      body     <- response.as[ListingResponse]
    yield assertEquals((body.price, body.currency), (BigDecimal("120.00"), "EUR"))

  test("reserve, release and mark-sold are idempotent per orderId"):
    val order                         = UUID.randomUUID()
    def twice(id: UUID, name: String) =
      (command(id, name, order), command(id, name, order)).mapN { (a, b) =>
        assertEquals((a.status, b.status), (Status.Ok, Status.Ok), name)
      }
    for
      listing      <- create()
      _            <- twice(listing.id, "reserve")
      afterReserve <- fetch(listing.id)
      _            <- twice(listing.id, "release")
      afterRelease <- fetch(listing.id)
      _            <- twice(listing.id, "reserve")
      _            <- twice(listing.id, "mark-sold")
      sold         <- fetch(listing.id)
    yield
      assertEquals((afterReserve.status, afterReserve.version), (ListingStatus.RESERVED, 1L))
      assertEquals((afterRelease.status, afterRelease.version), (ListingStatus.AVAILABLE, 2L))
      assertEquals((sold.status, sold.version, sold.reservedByOrder), (ListingStatus.SOLD, 4L, Some(order)))

  test("release or mark-sold with a different orderId is rejected with 409"):
    val (owner, intruder) = (UUID.randomUUID(), UUID.randomUUID())
    for
      listing  <- create()
      _        <- command(listing.id, "reserve", owner)
      release  <- command(listing.id, "release", intruder)
      markSold <- command(listing.id, "mark-sold", intruder)
      kind     <- problemType(release)
      stored   <- fetch(listing.id)
    yield
      assertEquals((release.status, markSold.status), (Status.Conflict, Status.Conflict))
      assertEquals(kind, "/problems/listing-not-reserved-by-order")
      assertEquals((stored.status, stored.reservedByOrder), (ListingStatus.RESERVED, Some(owner)))

  test("a sold listing can be neither reserved nor released"):
    val order = UUID.randomUUID()
    for
      listing <- create()
      _       <- command(listing.id, "reserve", order)
      _       <- command(listing.id, "mark-sold", order)
      reserve <- command(listing.id, "reserve", UUID.randomUUID())
      release <- command(listing.id, "release", order)
    yield assertEquals((reserve.status, release.status), (Status.Conflict, Status.Conflict))

  test("PATCH works only while AVAILABLE"):
    val patch = Json.obj("price" -> BigDecimal("99.50").asJson)
    for
      listing  <- create()
      updated  <- call(Method.PATCH, s"/listings/${listing.id}", Some(patch))
      body     <- updated.as[ListingResponse]
      _        <- command(listing.id, "reserve", UUID.randomUUID())
      rejected <- call(Method.PATCH, s"/listings/${listing.id}", Some(patch))
      kind     <- problemType(rejected)
    yield
      assertEquals(updated.status, Status.Ok)
      assertEquals((body.price, body.title, body.version), (BigDecimal("99.50"), listing.title, 1L))
      assertEquals(rejected.status, Status.Conflict)
      assertEquals(kind, "/problems/listing-not-available")

  test("pagination returns every listing exactly once, also for identical created_at"):
    val seller = UUID.randomUUID()
    val batch  = List.fill(25)(NewListing(seller, "Same tx", "", BigDecimal(10), "EUR"))
    def pages(cursor: Option[String], acc: List[ListingResponse]): IO[List[ListingResponse]] =
      val query = s"/listings?sellerId=$seller&limit=7" + cursor.fold("")(c => s"&cursor=$c")
      call(Method.GET, query).flatMap(_.as[ListingPageResponse]).flatMap { page =>
        assert(page.items.size <= 7)
        page.nextCursor.fold(IO.pure(acc ++ page.items))(c => pages(Some(c), acc ++ page.items))
      }
    for
      sameTimestamp <- batch.traverse(n => IO.randomUUID.map(_ -> n))
      _             <- sameTimestamp.traverse { case (id, n) => ListingSql.insert(id, n) }.transact(db())
      separate      <- List.fill(12)(create(seller)).sequence
      _             <- create()
      all           <- pages(None, Nil)
    yield
      val ids = all.map(_.id)
      assertEquals(ids.size, 37)
      assertEquals(ids.toSet, (sameTimestamp.map(_._1) ++ separate.map(_.id)).toSet)
      val keys = all.map(l => (l.createdAt, l.id.toString))
      assertEquals(keys, keys.sorted(using Ordering[(java.time.Instant, String)].reverse))

  test("status filter and query validation"):
    val seller = UUID.randomUUID()
    for
      a        <- create(seller)
      _        <- create(seller)
      _        <- command(a.id, "reserve", UUID.randomUUID())
      reserved <- call(Method.GET, s"/listings?sellerId=$seller&status=RESERVED").flatMap(_.as[ListingPageResponse])
      badLimit <- call(Method.GET, "/listings?limit=1000")
      badState <- call(Method.GET, "/listings?status=GONE")
      badCur   <- call(Method.GET, "/listings?cursor=xyz")
    yield
      assertEquals(reserved.items.map(_.id), List(a.id))
      assertEquals(reserved.nextCursor, None)
      assertEquals(List(badLimit, badState, badCur).map(_.status), List.fill(3)(Status.BadRequest))
