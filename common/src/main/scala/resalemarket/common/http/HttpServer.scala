package resalemarket.common.http

import cats.data.Kleisli
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, Port}
import org.http4s.{Header, HttpApp, HttpRoutes, Request}
import org.http4s.dsl.io.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.*
import org.http4s.server.Server
import org.http4s.server.middleware.CORS
import org.typelevel.ci.*
import org.typelevel.log4cats.{LoggerFactory, StructuredLogger}
import pureconfig.ConfigReader
import resalemarket.common.CorrelationId
import resalemarket.common.metrics.Metrics

import scala.concurrent.duration.*

/** `corsAllowedOrigins`: comma-separated browser origins (e.g. `http://localhost:8082`); empty disables CORS.
  * `maxConnections`: open connections the server accepts; beyond it new connections wait in the OS backlog and are then
  * refused.
  */
final case class HttpConfig(
    host: String,
    port: Int,
    shutdownTimeout: FiniteDuration,
    corsAllowedOrigins: String = "",
    maxConnections: Int = 1024
) derives ConfigReader:
  def allowedOrigins: Set[String] = corsAllowedOrigins.split(',').map(_.trim).filter(_.nonEmpty).toSet

object HttpServer:

  private val Uuid      = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}".r
  private val Technical = Set("/health", "/ready", "/metrics")

  /** The path as a route template: ids become `{id}`, so the metric label has a bounded set of values. */
  def routeOf(path: String): String =
    path.split('/').map(s => if Uuid.matches(s) || s.length > 64 then "{id}" else s).mkString("/") match
      case "" => "/"
      case r  => r

  /** Serves `routes` together with `/health`, `/ready` and `/metrics`. Every request gets a correlation id (echoed in
    * the response, logged, and in the logging context), is measured, and unhandled errors become a 500 Problem Details.
    */
  def withStandardRoutes(
      serviceName: String,
      config: HttpConfig,
      readiness: List[ReadinessCheck],
      metrics: Metrics,
      routes: HttpRoutes[IO] = HttpRoutes.empty[IO]
  )(using lf: LoggerFactory[IO]): Resource[IO, Server] =
    val logger = lf.getLoggerFromName(serviceName)
    Resource
      .make(logger.info(s"Starting $serviceName"))(_ => logger.info(s"$serviceName stopped"))
      .flatMap(_ => ember(config, httpApp(config, readiness, routes, metrics, logger)))
      .evalTap(server => logger.info(s"$serviceName listening on ${server.address}"))

  private[http] def httpApp(
      config: HttpConfig,
      readiness: List[ReadinessCheck],
      routes: HttpRoutes[IO],
      metrics: Metrics,
      logger: StructuredLogger[IO]
  ): HttpApp[IO] =
    val all = HealthRoutes(readiness) <+> metricsRoute(metrics) <+> routes
    withCors(
      config.allowedOrigins,
      withCorrelationId(observed(withProblemOnError(all.orNotFound, logger), metrics, logger))
    )

  private def metricsRoute(metrics: Metrics): HttpRoutes[IO] = HttpRoutes.of[IO] { case GET -> Root / "metrics" =>
    metrics.scrape.flatMap(body => Ok(body).map(_.putHeaders(Header.Raw(ci"Content-Type", Metrics.ContentType))))
  }

  // outermost, so error responses carry the CORS headers too
  private def withCors(origins: Set[String], app: HttpApp[IO]): HttpApp[IO] =
    if origins.isEmpty then app
    else
      CORS.policy
        .withAllowOriginHost(host => origins.contains(host.renderString))
        .withExposeHeadersIn(Set(ci"Location", CorrelationId.Header))
        .httpApp(app)

  private def ember(config: HttpConfig, app: HttpApp[IO]): Resource[IO, Server] =
    for
      host   <- Resource.eval(IO.fromOption(Host.fromString(config.host))(invalid("host", config.host)))
      port   <- Resource.eval(IO.fromOption(Port.fromInt(config.port))(invalid("port", config.port.toString)))
      server <- EmberServerBuilder
        .default[IO]
        .withHost(host)
        .withPort(port)
        .withHttpApp(app)
        .withShutdownTimeout(config.shutdownTimeout)
        .withMaxConnections(config.maxConnections)
        .build
    yield server

  /** One log line and one histogram observation per request (time to response headers). Health, readiness and scrapes
    * are measured but not logged.
    */
  private def observed(app: HttpApp[IO], metrics: Metrics, logger: StructuredLogger[IO]): HttpApp[IO] =
    Kleisli { req =>
      app.run(req).timed.flatMap { (elapsed, response) =>
        val route  = routeOf(req.uri.path.renderString)
        val status = response.status.code
        val ctx    = Map(
          "correlationId" -> correlationOf(req),
          "method"        -> req.method.name,
          "route"         -> route,
          "status"        -> status.toString,
          "durationMs"    -> elapsed.toMillis.toString
        )
        IO(metrics.httpRequests.labelValues(req.method.name, route, status.toString).observe(seconds(elapsed))) >>
          logger
            .info(ctx)(s"${req.method} ${req.uri.path} -> $status in ${elapsed.toMillis} ms")
            .unlessA(Technical(route))
            .as(response)
      }
    }

  private def seconds(d: FiniteDuration): Double = d.toNanos / 1e9

  private def correlationOf(req: Request[IO]): String =
    req.headers.get(CorrelationId.Header).map(_.head.value).getOrElse("")

  private def withProblemOnError(app: HttpApp[IO], logger: StructuredLogger[IO]): HttpApp[IO] =
    Kleisli { req =>
      app.run(req).handleErrorWith { e =>
        logger.error(Map("correlationId" -> correlationOf(req)), e)(s"Unhandled error for ${req.method} ${req.uri}") >>
          ProblemDetails.internal.response
      }
    }

  private def withCorrelationId(app: HttpApp[IO]): HttpApp[IO] =
    Kleisli { req =>
      CorrelationId.fromRequest(req).flatMap { id =>
        val header = Header.Raw(CorrelationId.Header, id.value)
        app.run(req.putHeaders(header)).map(_.putHeaders(header))
      }
    }

  private def invalid(field: String, value: String): Throwable =
    IllegalArgumentException(s"Invalid HTTP $field: '$value'")
