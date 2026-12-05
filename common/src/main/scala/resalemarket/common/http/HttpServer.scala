package resalemarket.common.http

import cats.data.Kleisli
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, Port}
import org.http4s.{Header, HttpApp, HttpRoutes}
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.*
import org.http4s.server.Server
import org.http4s.server.middleware.CORS
import org.typelevel.ci.*
import org.typelevel.log4cats.{Logger, LoggerFactory}
import pureconfig.ConfigReader
import resalemarket.common.CorrelationId

import scala.concurrent.duration.FiniteDuration

/** `corsAllowedOrigins`: comma-separated browser origins (e.g. `http://localhost:8082`); empty disables CORS. */
final case class HttpConfig(host: String, port: Int, shutdownTimeout: FiniteDuration, corsAllowedOrigins: String = "")
    derives ConfigReader:
  def allowedOrigins: Set[String] = corsAllowedOrigins.split(',').map(_.trim).filter(_.nonEmpty).toSet

object HttpServer:

  /** Serves `routes` together with `/health` and `/ready`. Every request gets a correlation id (echoed in the response)
    * and unhandled errors become a 500 Problem Details response.
    */
  def withStandardRoutes(
      serviceName: String,
      config: HttpConfig,
      readiness: List[ReadinessCheck],
      routes: HttpRoutes[IO] = HttpRoutes.empty[IO]
  )(using lf: LoggerFactory[IO]): Resource[IO, Server] =
    val logger = lf.getLoggerFromName(serviceName)
    Resource
      .make(logger.info(s"Starting $serviceName"))(_ => logger.info(s"$serviceName stopped"))
      .flatMap(_ => ember(config, httpApp(config, readiness, routes, logger)))
      .evalTap(server => logger.info(s"$serviceName listening on ${server.address}"))

  private[http] def httpApp(
      config: HttpConfig,
      readiness: List[ReadinessCheck],
      routes: HttpRoutes[IO],
      logger: Logger[IO]
  ): HttpApp[IO] =
    val app = withCorrelationId(withProblemOnError((HealthRoutes(readiness) <+> routes).orNotFound, logger))
    withCors(config.allowedOrigins, app)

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
        .build
    yield server

  private def withProblemOnError(app: HttpApp[IO], logger: Logger[IO]): HttpApp[IO] =
    Kleisli { req =>
      app.run(req).handleErrorWith { e =>
        logger.error(e)(s"Unhandled error for ${req.method} ${req.uri}") >> ProblemDetails.internal.response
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
