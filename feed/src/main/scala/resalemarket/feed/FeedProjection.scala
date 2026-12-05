package resalemarket.feed

import cats.effect.IO
import io.circe.Decoder
import resalemarket.common.consumer.{Outcome, PermanentFailure}
import resalemarket.common.events.EventEnvelope
import resalemarket.feed.db.{FeedRepository, FollowsRepository}
import resalemarket.feed.domain.*

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

/** Fan-out on write: one feed item per follower of the seller. Item keys come from the event alone, so redelivery
  * overwrites instead of duplicating; no processed-events table is needed.
  */
object FeedProjection:

  val SchemaVersion = 1

  // `title` is absent from ListingSold events published before it was added
  private final case class Payload(
      listingId: UUID,
      sellerId: UUID,
      title: Option[String],
      price: BigDecimal,
      currency: String
  ) derives Decoder

  private def kindOf(eventType: String): Option[FeedItemKind] = eventType match
    case "ListingCreated" => Some(FeedItemKind.NEW_LISTING)
    case "ListingSold"    => Some(FeedItemKind.SOLD)
    case _                => None

  def apply(follows: FollowsRepository, feed: FeedRepository, itemTtl: FiniteDuration): EventEnvelope => IO[Outcome] =
    e =>
      kindOf(e.eventType) match
        case None                                        => IO.pure(Outcome.Applied) // not shown in feeds
        case Some(_) if e.schemaVersion != SchemaVersion =>
          IO.raiseError(PermanentFailure(s"${e.eventType} schema version ${e.schemaVersion} is not supported"))
        case Some(kind) =>
          IO.fromEither(e.payload.as[Payload]).flatMap { p =>
            val expiresAt           = e.occurredAt.plusMillis(itemTtl.toMillis)
            def itemFor(user: UUID) =
              FeedItem(
                user,
                e.eventId,
                kind,
                p.listingId,
                p.sellerId,
                p.title,
                p.price,
                p.currency,
                e.occurredAt,
                expiresAt
              )
            follows
              .followers(p.sellerId)
              .chunkN(25)
              .parEvalMapUnordered(4)(chunk => feed.putAll(chunk.toList.map(itemFor)))
              .compile
              .drain
              .as(Outcome.Applied)
          }
