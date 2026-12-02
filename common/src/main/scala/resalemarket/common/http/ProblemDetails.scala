package resalemarket.common.http

import cats.effect.IO
import io.circe.{Json, JsonObject}
import io.circe.syntax.*
import org.http4s.{DecodeFailure, EntityDecoder, MediaType, Request, Response, Status}
import org.http4s.circe.*
import org.http4s.headers.`Content-Type`

/** RFC 9457 Problem Details. */
final case class ProblemDetails(
    problemType: String,
    title: String,
    status: Status,
    detail: Option[String] = None,
    extensions: JsonObject = JsonObject.empty
):
  def toJson: Json =
    Json.fromJsonObject(
      JsonObject(
        "type"   -> s"/problems/$problemType".asJson,
        "title"  -> title.asJson,
        "status" -> status.code.asJson,
        "detail" -> detail.asJson
      ).filter(!_._2.isNull).deepMerge(extensions)
    )

  def response: IO[Response[IO]] =
    IO.pure(
      Response[IO](status)
        .withEntity(toJson)
        .withContentType(`Content-Type`(ProblemDetails.MediaType))
    )

object ProblemDetails:
  val MediaType: MediaType = new MediaType("application", "problem+json")

  def validation(errors: Iterable[String]): ProblemDetails =
    ProblemDetails(
      "validation-error",
      "Request validation failed",
      Status.BadRequest,
      extensions = JsonObject("errors" -> errors.asJson)
    )

  def malformed(failure: DecodeFailure): ProblemDetails =
    ProblemDetails("malformed-request", "Malformed request body", Status.BadRequest, Some(failure.message))

  def notFound(detail: String): ProblemDetails =
    ProblemDetails("not-found", "Resource not found", Status.NotFound, Some(detail))

  val internal: ProblemDetails = ProblemDetails("internal-error", "Internal server error", Status.InternalServerError)

  extension (req: Request[IO])
    def decodeOrProblem[A](f: A => IO[Response[IO]])(using EntityDecoder[IO, A]): IO[Response[IO]] =
      req.attemptAs[A].value.flatMap(_.fold(malformed(_).response, f))
