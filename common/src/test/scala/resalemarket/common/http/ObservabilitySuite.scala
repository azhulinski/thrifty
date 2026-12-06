package resalemarket.common.http

import cats.effect.IO
import munit.CatsEffectSuite
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.http4s.*
import org.http4s.dsl.io.*
import org.http4s.implicits.*
import org.typelevel.ci.*
import org.typelevel.log4cats.noop.NoOpLogger
import resalemarket.common.consumer.EventConsumer
import resalemarket.common.metrics.Metrics

import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

class ObservabilitySuite extends CatsEffectSuite:

  private val routes = HttpRoutes.of[IO] {
    case GET -> Root / "listings" / UUIDVar(_) => Ok("one")
    case POST -> Root / "boom"                 => IO.raiseError(RuntimeException("boom"))
  }

  private def withApp[A](f: (HttpApp[IO], Metrics) => IO[A]): IO[A] =
    val metrics = Metrics.unregistered()
    f(HttpServer.httpApp(HttpConfig("0.0.0.0", 0, 1.second), Nil, routes, metrics, NoOpLogger[IO]), metrics)

  private def count(m: Metrics, method: String, route: String, status: String): Long =
    m.httpRequests
      .collect()
      .getDataPoints
      .asScala
      .find(p =>
        p.getLabels.get("method") == method && p.getLabels.get("route") == route && p.getLabels.get("status") == status
      )
      .fold(0L)(_.getCount)

  test("route templates replace ids, so the label has a bounded set of values"):
    assertEquals(HttpServer.routeOf("/listings/0b0e9c1e-8f4e-4f43-9a51-1a2b3c4d5e6f/reserve"), "/listings/{id}/reserve")
    assertEquals(HttpServer.routeOf("/users/0B0E9C1E-8F4E-4F43-9A51-1A2B3C4D5E6F/feed"), "/users/{id}/feed")
    assertEquals(HttpServer.routeOf("/checkout"), "/checkout")
    assertEquals(HttpServer.routeOf("/"), "/")
    assertEquals(HttpServer.routeOf(s"/payments/${"k" * 100}"), "/payments/{id}")

  test("every request is measured by route template and status, failures included"):
    withApp { (app, metrics) =>
      for
        _ <- app.run(Request[IO](Method.GET, uri"/listings/0b0e9c1e-8f4e-4f43-9a51-1a2b3c4d5e6f"))
        _ <- app.run(Request[IO](Method.GET, uri"/listings/5d19a068-4a64-4f43-9a51-1a2b3c4d5e6f"))
        r <- app.run(Request[IO](Method.POST, uri"/boom"))
      yield
        assertEquals(r.status, Status.InternalServerError)
        assertEquals(count(metrics, "GET", "/listings/{id}", "200"), 2L)
        assertEquals(count(metrics, "POST", "/boom", "500"), 1L)
    }

  test("/metrics serves the Prometheus text format"):
    withApp { (app, _) =>
      for
        _    <- app.run(Request[IO](Method.GET, uri"/listings/0b0e9c1e-8f4e-4f43-9a51-1a2b3c4d5e6f"))
        r    <- app.run(Request[IO](Method.GET, uri"/metrics"))
        body <- r.as[String]
      yield
        assertEquals(r.status, Status.Ok)
        assert(r.headers.get(ci"Content-Type").exists(_.head.value.startsWith("text/plain; version=0.0.4")))
        assert(body.contains("# TYPE http_server_request_duration_seconds histogram"), body.take(500))
        assert(
          body.linesIterator.exists(l =>
            l.startsWith("http_server_request_duration_seconds_count{") && l.contains("""route="/listings/{id}"""")
          )
        )
    }

  test("consumer lag is end offset minus committed offset, from 0 where nothing is committed yet"):
    val (p0, p1, p2) = (TopicPartition("t", 0), TopicPartition("t", 1), TopicPartition("t", 2))
    val end          = Map(p0 -> 100L, p1 -> 50L, p2 -> 7L)
    val committed    = Map(p0 -> OffsetAndMetadata(90L), p1 -> OffsetAndMetadata(50L))
    assertEquals(EventConsumer.lag(end, committed), 10L + 0L + 7L)
