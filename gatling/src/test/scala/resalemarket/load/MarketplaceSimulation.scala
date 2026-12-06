package resalemarket.load

import io.gatling.core.Predef._
import io.gatling.http.Predef._
import resalemarket.load.LoadConfig._

import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Random

/** Steady browsing and selling, plus a flash sale: many buyers checking out a small set of listings at once. The
  * `after` hook checks the invariant from the buyers' side: no listing has more than one CONFIRMED order, and every
  * listing with one is SOLD to exactly that order. `verify-flash-sale.sql` checks the same in the database.
  */
class MarketplaceSimulation extends Simulation {

  private val Final = Set("CONFIRMED", "CANCELLED", "REJECTED")

  private val flashIds = new AtomicReference[Vector[UUID]](Vector.empty)

  /** (listingId, orderId, final status) of every flash-sale checkout. */
  private val outcomes = new ConcurrentLinkedQueue[(String, String, String)]()

  before {
    flashIds.set(Vector.tabulate(flashListings)(i => Api.createListing(s"Flash item $i", BigDecimal(99))))
    println(s"Created $flashListings flash-sale listings; $flashBuyers buyers will arrive within $flashRamp")
  }

  private val protocol = http
    .acceptHeader("application/json")
    .contentTypeHeader("application/json")
    .header("X-Correlation-Id", "load-#{correlation}")

  private val ids = Iterator.continually(Map("correlation" -> UUID.randomUUID().toString))

  private val browse = scenario("browse")
    .feed(ids)
    .exec(
      http("list listings")
        .get(s"$listingsUrl/listings?limit=20")
        .check(
          status.is(200),
          jsonPath("$.nextCursor").optional.saveAs("cursor"),
          jsonPath("$.items[0].id").optional.saveAs("first")
        )
    )
    .doIf(session => session.contains("cursor")) {
      exec(
        http("list listings, next page").get(s"$listingsUrl/listings?limit=20&cursor=#{cursor}").check(status.is(200))
      )
    }
    .doIf(session => session.contains("first")) {
      exec(http("get listing").get(s"$listingsUrl/listings/#{first}").check(status.is(200)))
    }

  private val sellers = Iterator.continually(
    Map(
      "seller"      -> UUID.randomUUID().toString,
      "correlation" -> UUID.randomUUID().toString,
      "price"       -> (5 + Random.nextInt(500))
    )
  )

  private val sell = scenario("sell")
    .feed(sellers)
    .exec(
      http("create listing")
        .post(s"$listingsUrl/listings")
        .body(
          StringBody(
            """{"sellerId":"#{seller}","title":"Load item","description":"load test","price":#{price},"currency":"EUR"}"""
          )
        )
        .check(status.is(201))
    )

  private val buyers = Iterator.continually {
    val listings = flashIds.get()
    Map(
      "listingId"   -> listings(Random.nextInt(listings.size)).toString,
      "buyerId"     -> UUID.randomUUID().toString,
      "key"         -> UUID.randomUUID().toString,
      "correlation" -> UUID.randomUUID().toString
    )
  }

  private val flashSale = scenario("flash sale")
    .feed(buyers)
    .exec(
      http("checkout")
        .post(s"$ordersUrl/checkout")
        .header("Idempotency-Key", "#{key}")
        .body(StringBody("""{"listingId":"#{listingId}","buyerId":"#{buyerId}"}"""))
        .check(status.is(202), jsonPath("$.id").saveAs("orderId"), jsonPath("$.status").saveAs("status"))
    )
    .exitHereIfFailed
    // the time a buyer waits for the answer: the async saga, observed by polling
    .group("checkout until final status") {
      asLongAs(session =>
        !Final(session("status").as[String]) && session("polls").asOption[Int].getOrElse(0) < maxPolls
      ) {
        pause(pollInterval)
          .exec(
            http("order status")
              .get(s"$ordersUrl/orders/#{orderId}")
              .check(status.is(200), jsonPath("$.status").saveAs("status"))
          )
          .exec(session => session.set("polls", session("polls").asOption[Int].getOrElse(0) + 1))
      }
    }
    .exec { session =>
      outcomes.add((session("listingId").as[String], session("orderId").as[String], session("status").as[String]))
      session
    }

  setUp(
    browse.inject(constantUsersPerSec(browseRate.toDouble).during(duration)),
    sell.inject(constantUsersPerSec(sellRate.toDouble).during(duration)),
    flashSale.inject(nothingFor(flashDelay), rampUsers(flashBuyers).during(flashRamp))
  ).protocols(protocol)
    .assertions(global.failedRequests.percent.lt(1.0))

  after {
    val all        = outcomes.asScala.toList
    val byListing  = all.groupBy(_._1)
    val counts     = all.groupBy(_._3).map { case (s, l) => s"$s=${l.size}" }.toList.sorted.mkString(", ")
    val violations = flashIds.get().toList.flatMap { listing =>
      val confirmed      = byListing.getOrElse(listing.toString, Nil).filter(_._3 == "CONFIRMED").map(_._2)
      val (status, held) = Api.listingState(listing)
      confirmed match {
        case Nil                                                     => Nil
        case List(order) if status == "SOLD" && held.contains(order) => Nil
        case List(order) => List(s"$listing: order $order CONFIRMED but listing is $status (held by ${held.mkString})")
        case many        => List(s"$listing: ${many.size} CONFIRMED orders: ${many.mkString(", ")}")
      }
    }
    val unfinished = all.count(o => !Final(o._3))
    println(s"Flash sale: ${all.size} checkouts on ${flashIds.get().size} listings; $counts; $unfinished not final")
    if (violations.isEmpty)
      println("INVARIANT OK: no listing has more than one CONFIRMED order; every sold listing went to its order")
    else {
      violations.foreach(v => println(s"INVARIANT VIOLATED: $v"))
      throw new IllegalStateException(s"${violations.size} listings violate the sold-at-most-once invariant")
    }
  }
}
