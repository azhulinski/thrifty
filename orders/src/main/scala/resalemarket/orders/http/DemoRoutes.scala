package resalemarket.orders.http

import cats.effect.IO
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.headers.Location
import org.http4s.implicits.*

/** The static demo page (ADR 0005). It calls Listings and payments-mock directly, so they must allow this origin. */
object DemoRoutes:

  def apply(): HttpRoutes[IO] = HttpRoutes.of[IO] {
    case GET -> Root                => SeeOther(Location(uri"/demo"))
    case req @ GET -> Root / "demo" =>
      StaticFile.fromResource[IO]("/demo/index.html", Some(req)).getOrElseF(NotFound())
  }
