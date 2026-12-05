package resalemarket.orders.domain

import java.time.Instant
import java.util.UUID

enum OrderStatus:
  case PENDING, PAYMENT_UNKNOWN, CONFIRMED, CANCELLED, REJECTED

/** The next saga action to run; `DONE` when nothing is left (a `CANCELLED` order may still need `RELEASE`). */
enum SagaStep:
  case RESERVE, CHARGE, CHECK_PAYMENT, MARK_SOLD, RELEASE, DONE

final case class Order(
    id: UUID,
    idempotencyKey: String,
    listingId: UUID,
    buyerId: UUID,
    amount: Option[BigDecimal],
    currency: Option[String],
    status: OrderStatus,
    step: SagaStep,
    attempts: Int,
    lastError: Option[String],
    correlationId: String,
    version: Long,
    createdAt: Instant,
    updatedAt: Instant
)

final case class CheckoutRequest(listingId: UUID, buyerId: UUID)

enum CheckoutError:
  case KeyReusedWithDifferentBody(existing: Order)
