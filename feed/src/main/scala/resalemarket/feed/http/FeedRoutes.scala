package resalemarket.feed.http

import cats.data.{Validated, ValidatedNel}
import cats.effect.IO
import cats.syntax.all.*
import io.circe.Encoder
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import resalemarket.common.http.ProblemDetails
import resalemarket.feed.db.{FeedRepository, FollowsRepository}
import resalemarket.feed.domain.*

import java.time.Instant
import java.util.UUID

object FeedRoutes:

  val DefaultLimit = 20
  val MaxLimit     = 100

  private given Encoder[FeedItemKind] = Encoder.encodeString.contramap(_.toString)

  final case class FeedItemResponse(
      eventId: UUID,
      kind: FeedItemKind,
      listingId: UUID,
      sellerId: UUID,
      title: Option[String],
      price: BigDecimal,
      currency: String,
      occurredAt: Instant
  ) derives Encoder.AsObject

  final case class FeedPageResponse(items: List[FeedItemResponse], nextCursor: Option[String]) derives Encoder.AsObject

  private object LimitParam  extends OptionalValidatingQueryParamDecoderMatcher[Int]("limit")
  private object CursorParam extends OptionalQueryParamDecoderMatcher[String]("cursor")

  def apply(follows: FollowsRepository, feed: FeedRepository): HttpRoutes[IO] = HttpRoutes.of[IO] {
    case POST -> Root / "users" / UUIDVar(user) / "follows" / UUIDVar(seller) =>
      if user == seller then ProblemDetails.validation(List("users cannot follow themselves")).response
      else IO.realTimeInstant.flatMap(follows.follow(user, seller, _)) >> NoContent()

    case DELETE -> Root / "users" / UUIDVar(user) / "follows" / UUIDVar(seller) =>
      follows.unfollow(user, seller) >> NoContent()

    case GET -> Root / "users" / UUIDVar(user) / "feed" :? LimitParam(limit) +& CursorParam(cursor) =>
      (validLimit(limit), validCursor(cursor)).tupled match
        case Validated.Invalid(errors)      => ProblemDetails.validation(errors.toList).response
        case Validated.Valid((n, afterKey)) =>
          feed.page(user, n, afterKey).flatMap { page =>
            Ok(FeedPageResponse(page.items.map(toResponse), page.nextCursor))
          }
  }

  private def validLimit(limit: Option[ValidatedNel[ParseFailure, Int]]): ValidatedNel[String, Int] =
    limit match
      case None                                                => DefaultLimit.validNel
      case Some(Validated.Valid(l)) if l >= 1 && l <= MaxLimit => l.validNel
      case Some(_)                                             => s"limit must be between 1 and $MaxLimit".invalidNel

  private def validCursor(cursor: Option[String]): ValidatedNel[String, Option[String]] =
    cursor.traverse(c => FeedCursor.decode(c).toValidNel("cursor is invalid"))

  private def toResponse(i: FeedItem) =
    FeedItemResponse(i.eventId, i.kind, i.listingId, i.sellerId, i.title, i.price, i.currency, i.occurredAt)
