package resalemarket.common.http

import cats.effect.IO
import cats.syntax.all.*
import io.circe.Json
import io.circe.syntax.*
import org.http4s.HttpRoutes
import org.http4s.circe.*
import org.http4s.dsl.io.*

import scala.concurrent.duration.*

final case class ReadinessCheck(name: String, probe: IO[Unit])

object HealthRoutes:

  def apply(checks: List[ReadinessCheck], timeout: FiniteDuration = 2.seconds): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case GET -> Root / "health" =>
        Ok(Json.obj("status" -> "UP".asJson))

      case GET -> Root / "ready" =>
        checks.parTraverse(run(_, timeout)).flatMap { results =>
          val body = Json.obj(
            "status" -> status(results.forall(_._2.isRight)).asJson,
            "checks" -> Json.obj(results.map { case (name, result) => name -> render(result) }*)
          )
          if results.forall(_._2.isRight) then Ok(body) else ServiceUnavailable(body)
        }
    }

  private def run(check: ReadinessCheck, timeout: FiniteDuration): IO[(String, Either[String, Unit])] =
    check.probe
      .timeoutAndForget(timeout) // plain `timeout` waits for uncancelable JDBC connection waits
      .attempt
      .map(result => check.name -> result.leftMap(describe(_, timeout)))

  private def describe(error: Throwable, timeout: FiniteDuration): String = error match
    case _: java.util.concurrent.TimeoutException => s"timed out after $timeout"
    case e                                        => Option(e.getMessage).getOrElse(e.getClass.getSimpleName)

  private def status(up: Boolean): String = if up then "UP" else "DOWN"

  private def render(result: Either[String, Unit]): Json = result match
    case Right(_)    => Json.obj("status" -> "UP".asJson)
    case Left(error) => Json.obj("status" -> "DOWN".asJson, "error" -> error.asJson)
