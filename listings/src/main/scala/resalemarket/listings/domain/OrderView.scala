package resalemarket.listings.domain

import java.time.Instant
import java.util.UUID

/** Order statuses as published on `order-events`. Listings keeps its own copy: the event is the contract. */
enum OrderStatus:
  case PENDING, PAYMENT_UNKNOWN, CONFIRMED, CANCELLED, REJECTED

  /** Orders only move forward, so the view never accepts a lower rank (a replayed or late event). */
  def rank: Int = this match
    case PENDING         => 0
    case PAYMENT_UNKNOWN => 1
    case _               => 2

final case class OrderView(orderId: UUID, listingId: UUID, status: OrderStatus, correlationId: String)

final case class StuckReservation(listingId: UUID, orderId: UUID, reservedSince: Instant, order: Option[OrderView])

enum Verdict:
  case Release
  case KeepInProgress(status: OrderStatus)
  case Anomaly(reason: String)

object Verdict:

  /** Positive evidence only: release when the view shows the reserving order failed; anything else keeps it. */
  def of(order: Option[OrderView]): Verdict = order.map(_.status) match
    case Some(OrderStatus.CANCELLED | OrderStatus.REJECTED)            => Release
    case Some(s @ (OrderStatus.PENDING | OrderStatus.PAYMENT_UNKNOWN)) => KeepInProgress(s)
    case Some(OrderStatus.CONFIRMED) => Anomaly("order is CONFIRMED but the listing is still RESERVED")
    case None                        => Anomaly("order is missing from the local view (lag or lost event)")
