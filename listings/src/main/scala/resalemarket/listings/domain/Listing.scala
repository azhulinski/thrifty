package resalemarket.listings.domain

import java.time.Instant
import java.util.UUID

enum ListingStatus:
  case AVAILABLE, RESERVED, SOLD

enum ListingState:
  case Available
  case Reserved(orderId: UUID)
  case Sold(orderId: UUID)

  def status: ListingStatus = this match
    case Available   => ListingStatus.AVAILABLE
    case Reserved(_) => ListingStatus.RESERVED
    case Sold(_)     => ListingStatus.SOLD

  def reservedBy: Option[UUID] = this match
    case Available    => None
    case Reserved(id) => Some(id)
    case Sold(id)     => Some(id)

object ListingState:
  def from(status: ListingStatus, orderId: Option[UUID]): Either[String, ListingState] = (status, orderId) match
    case (ListingStatus.AVAILABLE, None)    => Right(Available)
    case (ListingStatus.RESERVED, Some(id)) => Right(Reserved(id))
    case (ListingStatus.SOLD, Some(id))     => Right(Sold(id))
    case other                              => Left(s"Inconsistent listing state: $other")

final case class Listing(
    id: UUID,
    sellerId: UUID,
    title: String,
    description: String,
    price: BigDecimal,
    currency: String,
    state: ListingState,
    version: Long,
    createdAt: Instant,
    updatedAt: Instant
)

final case class NewListing(sellerId: UUID, title: String, description: String, price: BigDecimal, currency: String)

final case class ListingPatch(
    title: Option[String],
    description: Option[String],
    price: Option[BigDecimal],
    currency: Option[String]
)

final case class ListingQuery(sellerId: Option[UUID], status: Option[ListingStatus], limit: Int, after: Option[Cursor])

final case class Page[A](items: List[A], next: Option[Cursor])
