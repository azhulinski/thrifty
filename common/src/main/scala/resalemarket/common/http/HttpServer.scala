package resalemarket.common.http

import cats.effect.{IO, Resource}
import com.comcast.ip4s.{Host, Port}
import org.http4s.HttpApp
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server
import pureconfig.ConfigReader

import scala.concurrent.duration.FiniteDuration

final case class HttpConfig(host: String, port: Int, shutdownTimeout: FiniteDuration) derives ConfigReader

object HttpServer:

  def resource(config: HttpConfig, app: HttpApp[IO]): Resource[IO, Server] =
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

  private def invalid(field: String, value: String): Throwable =
    IllegalArgumentException(s"Invalid HTTP $field: '$value'")
