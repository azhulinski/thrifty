package resalemarket.orders.http

import cats.effect.IO
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.headers.{`Content-Type`, Location}
import org.http4s.implicits.*

class DemoRoutesSuite extends CatsEffectSuite:

  private def get(uri: Uri) = DemoRoutes().orNotFound.run(Request[IO](Method.GET, uri))

  test("/demo serves the page"):
    for
      r    <- get(uri"/demo")
      body <- r.as[String]
    yield
      assertEquals(r.status, Status.Ok)
      assert(r.headers.get[`Content-Type`].exists(_.mediaType == MediaType.text.html))
      assert(body.contains("Flash sale"))

  test("/ redirects to the demo"):
    get(uri"/").map { r =>
      assertEquals(r.status, Status.SeeOther)
      assertEquals(r.headers.get[Location].map(_.uri), Some(uri"/demo"))
    }
