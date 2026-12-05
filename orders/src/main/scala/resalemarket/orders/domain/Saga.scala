package resalemarket.orders.domain

import resalemarket.orders.domain.OrderStatus.*
import resalemarket.orders.domain.SagaStep.*

/** What running a saga step produced. `Failed` means the call itself failed: the outcome is not known. */
enum StepOutcome:
  case Reserved(price: BigDecimal, currency: String)
  case ListingUnavailable
  case Charged
  case Declined
  case ChargeUnknown
  case PaymentSucceeded
  case PaymentFailed
  case PaymentNotFound
  case Sold
  case Released
  case Failed(reason: String)

/** `retry` keeps the order on its step and waits with backoff before the next attempt. */
final case class Next(
    status: OrderStatus,
    step: SagaStep,
    price: Option[(BigDecimal, String)] = None,
    retry: Option[String] = None
)

object Saga:

  /** Failed `reserve` calls before cancelling; `release` then undoes a reservation that may exist. */
  val MaxReserveAttempts = 5

  def decide(order: Order, outcome: StepOutcome): Next =
    import StepOutcome.*
    (order.step, outcome) match
      case (RESERVE, Reserved(price, currency)) => Next(order.status, CHARGE, Some(price -> currency))
      case (RESERVE, ListingUnavailable)        => Next(REJECTED, DONE)
      case (RESERVE, Failed(_)) if order.attempts + 1 >= MaxReserveAttempts => Next(CANCELLED, RELEASE)

      case (CHARGE, Charged)                   => Next(order.status, MARK_SOLD)
      case (CHARGE, Declined)                  => Next(CANCELLED, RELEASE)
      case (CHARGE, ChargeUnknown | Failed(_)) => Next(order.status, CHECK_PAYMENT)

      case (CHECK_PAYMENT, PaymentSucceeded)                => Next(order.status, MARK_SOLD)
      case (CHECK_PAYMENT, PaymentFailed | PaymentNotFound) => Next(CANCELLED, RELEASE)
      // never compensate while the outcome is unknown
      case (CHECK_PAYMENT, Failed(reason)) => Next(PAYMENT_UNKNOWN, CHECK_PAYMENT, retry = Some(reason))

      case (MARK_SOLD, Sold)   => Next(CONFIRMED, DONE)
      case (RELEASE, Released) => Next(order.status, DONE)
      case (step, Failed(why)) => Next(order.status, step, retry = Some(why))
      case (step, unexpected)  => throw IllegalStateException(s"Outcome $unexpected is impossible at step $step")
