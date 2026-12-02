package resalemarket.listings.http

import io.circe.{Codec, Decoder, Encoder}
import resalemarket.listings.domain.*

import java.time.Instant
import java.util.UUID
import scala.util.Try

object ListingJson:

  given Encoder[ListingStatus] = Encoder.encodeString.contramap(_.toString)
  given Decoder[ListingStatus] = Decoder.decodeString.emapTry(s => Try(ListingStatus.valueOf(s)))

  final case class CreateListingRequest(
      sellerId: UUID,
      title: String,
      description: String,
      price: BigDecimal,
      currency: String
  ) derives Decoder:
    def toDomain: NewListing = NewListing(sellerId, title, description, price, currency)

  final case class PatchListingRequest(
      title: Option[String],
      description: Option[String],
      price: Option[BigDecimal],
      currency: Option[String]
  ) derives Decoder:
    def toDomain: ListingPatch = ListingPatch(title, description, price, currency)

  final case class ReservationRequest(orderId: UUID) derives Codec.AsObject

  final case class ListingResponse(
      id: UUID,
      sellerId: UUID,
      title: String,
      description: String,
      price: BigDecimal,
      currency: String,
      status: ListingStatus,
      reservedByOrder: Option[UUID],
      version: Long,
      createdAt: Instant,
      updatedAt: Instant
  ) derives Codec.AsObject

  object ListingResponse:
    def from(l: Listing): ListingResponse =
      ListingResponse(
        l.id,
        l.sellerId,
        l.title,
        l.description,
        l.price,
        l.currency,
        l.state.status,
        l.state.reservedBy,
        l.version,
        l.createdAt,
        l.updatedAt
      )

  final case class ListingPageResponse(items: List[ListingResponse], nextCursor: Option[String]) derives Codec.AsObject
