package resalemarket.orders.domain

import io.circe.{Encoder, Json}
import io.circe.syntax.*
import resalemarket.common.events.EventEnvelope

import java.time.Instant
import java.util.UUID

/** One event per status change; the type is derived from the new status. */
final case class OrderEvent(
    orderId: UUID,
    listingId: UUID,
    buyerId: UUID,
    status: OrderStatus,
    amount: Option[BigDecimal],
    currency: Option[String],
    occurredAt: Instant
)

object OrderEvent:

  val SchemaVersion = 1

  private given Encoder[OrderStatus] = Encoder.encodeString.contramap(_.toString)
  private given Encoder[OrderEvent]  = Encoder.AsObject.derived

  def eventType(status: OrderStatus): String = status match
    case OrderStatus.PENDING         => "OrderCreated"
    case OrderStatus.PAYMENT_UNKNOWN => "OrderPaymentUnknown"
    case OrderStatus.CONFIRMED       => "OrderConfirmed"
    case OrderStatus.CANCELLED       => "OrderCancelled"
    case OrderStatus.REJECTED        => "OrderRejected"

  def envelope(order: Order, eventId: UUID): EventEnvelope =
    val event =
      OrderEvent(order.id, order.listingId, order.buyerId, order.status, order.amount, order.currency, order.updatedAt)
    EventEnvelope(
      eventId,
      eventType(order.status),
      SchemaVersion,
      order.id,
      order.updatedAt,
      order.correlationId,
      event.asJson: Json
    )
