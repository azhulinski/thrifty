package resalemarket.common.http

import cats.data.Kleisli
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, Port}
import org.http4s.{Header, HttpApp, HttpRoutes}
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.implicits.*
import org.http4s.server.Server
import org.typelevel.log4cats.{Logger, LoggerFactory}
import pureconfig.ConfigReader
import resalemarket.common.CorrelationId

import scala.concurrent.duration.FiniteDuration

final case class HttpConfig(host: String, port: Int, shutdownTimeout: FiniteDuration) derives ConfigReader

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
    val app    = withCorrelationId(withProblemOnError((HealthRoutes(readiness) <+> routes).orNotFound, logger))
    Resource
      .make(logger.info(s"Starting $serviceName"))(_ => logger.info(s"$serviceName stopped"))
      .flatMap(_ => ember(config, app))
      .evalTap(server => logger.info(s"$serviceName listening on ${server.address}"))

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
