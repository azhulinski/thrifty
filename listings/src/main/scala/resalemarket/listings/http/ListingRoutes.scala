package resalemarket.listings.http

import cats.data.ValidatedNel
import cats.effect.IO
import cats.syntax.all.*
import io.circe.JsonObject
import io.circe.syntax.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.http4s.headers.Location
import resalemarket.common.CorrelationId
import resalemarket.common.http.ProblemDetails
import resalemarket.common.http.ProblemDetails.decodeOrProblem
import resalemarket.listings.ListingService
import resalemarket.listings.domain.*
import resalemarket.listings.domain.ListingCommand.*
import resalemarket.listings.http.ListingJson.{*, given}

import java.util.UUID
import scala.util.Try

object ListingRoutes:

  val DefaultLimit = 20
  val MaxLimit     = 100

  private def parsing[A](f: String => A): QueryParamDecoder[A] =
    QueryParamDecoder[String].emap(s => Try(f(s)).toEither.leftMap(_ => ParseFailure(s, s)))

  given QueryParamDecoder[UUID]          = parsing(UUID.fromString)
  given QueryParamDecoder[ListingStatus] = parsing(ListingStatus.valueOf)

  private object SellerIdParam extends OptionalValidatingQueryParamDecoderMatcher[UUID]("sellerId")
  private object StatusParam   extends OptionalValidatingQueryParamDecoderMatcher[ListingStatus]("status")
  private object LimitParam    extends OptionalValidatingQueryParamDecoderMatcher[Int]("limit")
  private object CursorParam   extends OptionalQueryParamDecoderMatcher[String]("cursor")

  def apply(service: ListingService): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case req @ POST -> Root / "listings" =>
        req.decodeOrProblem[CreateListingRequest] { body =>
          Validation
            .newListing(body.toDomain)
            .fold(
              errors => ProblemDetails.validation(errors.toList).response,
              valid =>
                CorrelationId.within(req)(service.create(valid)).flatMap { listing =>
                  Created(ListingResponse.from(listing), Location(Uri.unsafeFromString(s"/listings/${listing.id}")))
                }
            )
        }

      case GET -> Root / "listings" / UUIDVar(id) =>
        service.get(id).flatMap(respond(id))

      case GET -> Root / "listings" :? SellerIdParam(seller) +& StatusParam(status) +& LimitParam(limit) +&
          CursorParam(cursor) =>
        query(seller, status, limit, cursor).fold(
          errors => ProblemDetails.validation(errors.toList).response,
          q =>
            service.list(q).flatMap { page =>
              Ok(ListingPageResponse(page.items.map(ListingResponse.from), page.next.map(_.encode)))
            }
        )

      case req @ PATCH -> Root / "listings" / UUIDVar(id) =>
        req.decodeOrProblem[PatchListingRequest] { body =>
          Validation
            .patch(body.toDomain)
            .fold(
              errors => ProblemDetails.validation(errors.toList).response,
              p => CorrelationId.within(req)(service.update(id, p)).flatMap(respond(id))
            )
        }

      case req @ POST -> Root / "listings" / UUIDVar(id) / "reserve" =>
        command(service, req, id, Reserve.apply)

      case req @ POST -> Root / "listings" / UUIDVar(id) / "release" =>
        command(service, req, id, Release.apply)

      case req @ POST -> Root / "listings" / UUIDVar(id) / "mark-sold" =>
        command(service, req, id, MarkSold.apply)
    }

  private def command(
      service: ListingService,
      req: Request[IO],
      id: UUID,
      toCommand: UUID => ListingCommand
  ): IO[Response[IO]] =
    req.decodeOrProblem[ReservationRequest] { body =>
      CorrelationId.within(req)(service.execute(id, toCommand(body.orderId)).map(_.map(_.listing))).flatMap(respond(id))
    }

  private def respond(id: UUID)(result: Either[ListingError, Listing]): IO[Response[IO]] =
    result.fold(problem(id, _).response, listing => Ok(ListingResponse.from(listing)))

  def problem(id: UUID, error: ListingError): ProblemDetails = error match
    case ListingError.NotFound              => ProblemDetails.notFound(s"Listing $id not found")
    case ListingError.NotAvailable(current) =>
      ProblemDetails(
        "listing-not-available",
        "Listing is not available",
        Status.Conflict,
        Some(s"Listing $id is $current"),
        JsonObject("currentStatus" -> current.asJson)
      )
    case ListingError.NotReservedByOrder(current) =>
      ProblemDetails(
        "listing-not-reserved-by-order",
        "Listing is not reserved by this order",
        Status.Conflict,
        Some(s"Listing $id is $current and not reserved by the given order"),
        JsonObject("currentStatus" -> current.asJson)
      )

  private def query(
      seller: Option[ValidatedNel[ParseFailure, UUID]],
      status: Option[ValidatedNel[ParseFailure, ListingStatus]],
      limit: Option[ValidatedNel[ParseFailure, Int]],
      cursor: Option[String]
  ): ValidatedNel[String, ListingQuery] =
    def param[A](name: String, v: Option[ValidatedNel[ParseFailure, A]]) =
      v.sequence.leftMap(_ => s"invalid $name").toValidatedNel
    val validLimit = param("limit", limit).andThen {
      case None                               => DefaultLimit.validNel
      case Some(l) if l >= 1 && l <= MaxLimit => l.validNel
      case Some(_)                            => s"limit must be between 1 and $MaxLimit".invalidNel
    }
    val validCursor = cursor.traverse(Cursor.decode).toValidatedNel
    (param("sellerId", seller), param("status", status), validLimit, validCursor).mapN(ListingQuery.apply)
