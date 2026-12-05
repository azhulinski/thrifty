package resalemarket.listings.consumer

import cats.syntax.all.*
import doobie.*
import io.circe.Decoder
import resalemarket.common.consumer.PermanentFailure
import resalemarket.common.events.EventEnvelope
import resalemarket.listings.db.OrderViewSql
import resalemarket.listings.domain.*

import java.util.UUID
import scala.util.Try

/** Builds `order_view` from `order-events`; runs inside the idempotent consumer's transaction. */
object OrderViewProjection:

  val SchemaVersion = 1
  val EventTypes    = Set("OrderCreated", "OrderPaymentUnknown", "OrderConfirmed", "OrderCancelled", "OrderRejected")

  private given Decoder[OrderStatus] = Decoder.decodeString.emapTry(s => Try(OrderStatus.valueOf(s)))

  private final case class Payload(orderId: UUID, listingId: UUID, status: OrderStatus) derives Decoder

  def handle(e: EventEnvelope): ConnectionIO[Unit] =
    if !EventTypes(e.eventType) then FC.unit // not relevant to this view
    else if e.schemaVersion != SchemaVersion then
      FC.raiseError(PermanentFailure(s"${e.eventType} schema version ${e.schemaVersion} is not supported"))
    else
      e.payload
        .as[Payload]
        .liftTo[ConnectionIO]
        .flatMap(p => OrderViewSql.upsert(OrderView(p.orderId, p.listingId, p.status, e.correlationId), e.occurredAt))
        .void
