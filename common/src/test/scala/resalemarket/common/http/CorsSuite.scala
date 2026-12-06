package resalemarket.common.http

import cats.effect.IO
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.implicits.*
import org.typelevel.ci.*
import org.typelevel.log4cats.noop.NoOpLogger
import resalemarket.common.metrics.Metrics

import scala.concurrent.duration.*

class CorsSuite extends CatsEffectSuite:

  private val routes = HttpRoutes.of[IO] { case POST -> Root / "things" => Created("ok") }

  private def app(origins: String) =
    HttpServer.httpApp(HttpConfig("0.0.0.0", 0, 1.second, origins), Nil, routes, Metrics.unregistered(), NoOpLogger[IO])

  private def from(origin: String, method: Method = Method.POST) =
    Request[IO](method, uri"/things").putHeaders(Header.Raw(ci"Origin", origin))

  private def preflight(origin: String) =
    from(origin, Method.OPTIONS).putHeaders(
      Header.Raw(ci"Access-Control-Request-Method", "POST"),
      Header.Raw(ci"Access-Control-Request-Headers", "content-type, idempotency-key")
    )

  private def allowOrigin(r: Response[IO]) = r.headers.get(ci"Access-Control-Allow-Origin").map(_.head.value)

  test("allowed origin passes the preflight and may send Idempotency-Key"):
    app("http://localhost:8082").run(preflight("http://localhost:8082")).map { r =>
      assertEquals(allowOrigin(r), Some("http://localhost:8082"))
      assert(r.headers.get(ci"Access-Control-Allow-Headers").exists(_.head.value.contains("idempotency-key")))
    }

  test("allowed origin can read Location and X-Correlation-Id"):
    app("http://localhost:8082").run(from("http://localhost:8082")).map { r =>
      assertEquals(r.status, Status.Created)
      val exposed = r.headers.get(ci"Access-Control-Expose-Headers").map(_.head.value.toLowerCase).getOrElse("")
      assert(exposed.contains("location") && exposed.contains("x-correlation-id"), exposed)
    }

  test("other origins get no CORS headers"):
    app("http://localhost:8082").run(preflight("http://evil.example")).map(r => assertEquals(allowOrigin(r), None))

  test("CORS is off when no origins are configured"):
    app("").run(preflight("http://localhost:8082")).map(r => assertEquals(allowOrigin(r), None))
