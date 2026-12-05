package resalemarket.listings.domain

import io.circe.{Encoder, Json}
import io.circe.syntax.*
import resalemarket.common.CorrelationId
import resalemarket.common.events.EventEnvelope

import java.time.Instant
import java.util.UUID

sealed trait ListingEvent extends Product:
  def listingId: UUID
  def occurredAt: Instant

object ListingEvent:

  val SchemaVersion = 1

  final case class ListingCreated(
      listingId: UUID,
      sellerId: UUID,
      title: String,
      description: String,
      price: BigDecimal,
      currency: String,
      occurredAt: Instant
  ) extends ListingEvent derives Encoder.AsObject

  final case class ListingUpdated(
      listingId: UUID,
      sellerId: UUID,
      title: String,
      description: String,
      price: BigDecimal,
      currency: String,
      occurredAt: Instant
  ) extends ListingEvent derives Encoder.AsObject

  final case class ListingReserved(
      listingId: UUID,
      sellerId: UUID,
      orderId: UUID,
      price: BigDecimal,
      currency: String,
      occurredAt: Instant
  ) extends ListingEvent derives Encoder.AsObject

  final case class ListingReleased(listingId: UUID, sellerId: UUID, orderId: UUID, occurredAt: Instant)
      extends ListingEvent derives Encoder.AsObject

  final case class ListingSold(
      listingId: UUID,
      sellerId: UUID,
      orderId: UUID,
      title: String,
      price: BigDecimal,
      currency: String,
      occurredAt: Instant
  ) extends ListingEvent derives Encoder.AsObject

  def created(l: Listing): ListingEvent =
    ListingCreated(l.id, l.sellerId, l.title, l.description, l.price, l.currency, l.createdAt)

  def updated(l: Listing): ListingEvent =
    ListingUpdated(l.id, l.sellerId, l.title, l.description, l.price, l.currency, l.updatedAt)

  def transitioned(command: ListingCommand, l: Listing): ListingEvent = command match
    case ListingCommand.Reserve(order)  => ListingReserved(l.id, l.sellerId, order, l.price, l.currency, l.updatedAt)
    case ListingCommand.Release(order)  => ListingReleased(l.id, l.sellerId, order, l.updatedAt)
    case ListingCommand.MarkSold(order) =>
      ListingSold(l.id, l.sellerId, order, l.title, l.price, l.currency, l.updatedAt)

  def envelope(event: ListingEvent, eventId: UUID, correlationId: CorrelationId): EventEnvelope =
    val payload: Json = event match
      case e: ListingCreated  => e.asJson
      case e: ListingUpdated  => e.asJson
      case e: ListingReserved => e.asJson
      case e: ListingReleased => e.asJson
      case e: ListingSold     => e.asJson
    EventEnvelope(
      eventId,
      event.productPrefix,
      SchemaVersion,
      event.listingId,
      event.occurredAt,
      correlationId.value,
      payload
    )
