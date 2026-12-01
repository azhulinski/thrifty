package resalemarket.common.http

import cats.effect.IO
import io.circe.Json
import munit.CatsEffectSuite
import org.http4s.circe.*
import org.http4s.implicits.*
import org.http4s.{Method, Request, Status}

import scala.concurrent.duration.*

class HealthRoutesSuite extends CatsEffectSuite:

  private val up      = ReadinessCheck("up", IO.unit)
  private val down    = ReadinessCheck("down", IO.raiseError(RuntimeException("connection refused")))
  private val hanging = ReadinessCheck("hanging", IO.never)

  private def get(checks: List[ReadinessCheck], path: String) =
    HealthRoutes(checks, timeout = 200.millis).orNotFound
      .run(Request[IO](Method.GET, uri"/".addPath(path)))

  test("/health is 200 even when a dependency is down"):
    get(List(down), "health").map(r => assertEquals(r.status, Status.Ok))

  test("/ready is 200 when every check passes"):
    get(List(up), "ready").map(r => assertEquals(r.status, Status.Ok))

  test("/ready is 200 with no dependencies"):
    get(Nil, "ready").map(r => assertEquals(r.status, Status.Ok))

  test("/ready is 503 and names the failing dependency"):
    for
      response <- get(List(up, down), "ready")
      body     <- response.as[Json]
    yield
      assertEquals(response.status, Status.ServiceUnavailable)
      assertEquals(body.hcursor.downField("checks").downField("down").get[String]("status"), Right("DOWN"))
      assertEquals(body.hcursor.downField("checks").downField("up").get[String]("status"), Right("UP"))

  test("/ready treats a hanging dependency as down instead of hanging itself"):
    get(List(hanging), "ready").map(r => assertEquals(r.status, Status.ServiceUnavailable))

  test("/ready answers on time even when the probe cannot be cancelled"):
    val stuck = ReadinessCheck("stuck", IO.uncancelable(_ => IO.sleep(10.seconds)))
    get(List(stuck), "ready").timed.map { case (elapsed, r) =>
      assertEquals(r.status, Status.ServiceUnavailable)
      assert(elapsed < 2.seconds, s"took $elapsed")
    }
