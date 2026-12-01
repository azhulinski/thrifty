package resalemarket.common.http

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import org.http4s.HttpRoutes
import org.http4s.implicits.*
import org.http4s.server.Server
import org.typelevel.log4cats.LoggerFactory

object ServiceRuntime:

  def httpServer(
      serviceName: String,
      config: HttpConfig,
      readiness: List[ReadinessCheck],
      routes: HttpRoutes[IO] = HttpRoutes.empty[IO]
  )(using lf: LoggerFactory[IO]): Resource[IO, Server] =
    val logger = lf.getLoggerFromName(serviceName)
    val app    = (HealthRoutes(readiness) <+> routes).orNotFound
    Resource
      .make(logger.info(s"Starting $serviceName"))(_ => logger.info(s"$serviceName stopped"))
      .flatMap(_ => HttpServer.resource(config, app))
      .evalTap(server => logger.info(s"$serviceName listening on ${server.address}"))
