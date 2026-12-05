package resalemarket.orders.domain

import munit.FunSuite
import resalemarket.orders.domain.OrderStatus.*
import resalemarket.orders.domain.SagaStep.*
import resalemarket.orders.domain.StepOutcome.*

import java.time.Instant
import java.util.UUID

class SagaSuite extends FunSuite:

  private def order(step: SagaStep, status: OrderStatus = PENDING, attempts: Int = 0) =
    Order(
      UUID.randomUUID(),
      "k",
      UUID.randomUUID(),
      UUID.randomUUID(),
      Some(BigDecimal(10)),
      Some("EUR"),
      status,
      step,
      attempts,
      None,
      "c",
      0,
      Instant.EPOCH,
      Instant.EPOCH
    )

  private val cases: List[(SagaStep, OrderStatus, StepOutcome, OrderStatus, SagaStep)] = List(
    (RESERVE, PENDING, Reserved(BigDecimal(10), "EUR"), PENDING, CHARGE),
    (RESERVE, PENDING, ListingUnavailable, REJECTED, DONE),
    (CHARGE, PENDING, Charged, PENDING, MARK_SOLD),
    (CHARGE, PENDING, Declined, CANCELLED, RELEASE),
    (CHARGE, PENDING, ChargeUnknown, PENDING, CHECK_PAYMENT),
    (CHARGE, PENDING, Failed("boom"), PENDING, CHECK_PAYMENT),
    (CHECK_PAYMENT, PENDING, PaymentSucceeded, PENDING, MARK_SOLD),
    (CHECK_PAYMENT, PAYMENT_UNKNOWN, PaymentSucceeded, PAYMENT_UNKNOWN, MARK_SOLD),
    (CHECK_PAYMENT, PENDING, PaymentFailed, CANCELLED, RELEASE),
    (CHECK_PAYMENT, PAYMENT_UNKNOWN, PaymentNotFound, CANCELLED, RELEASE),
    (CHECK_PAYMENT, PENDING, Failed("down"), PAYMENT_UNKNOWN, CHECK_PAYMENT),
    (MARK_SOLD, PENDING, Sold, CONFIRMED, DONE),
    (MARK_SOLD, PAYMENT_UNKNOWN, Sold, CONFIRMED, DONE),
    (MARK_SOLD, PENDING, Failed("down"), PENDING, MARK_SOLD),
    (RELEASE, CANCELLED, Released, CANCELLED, DONE),
    (RELEASE, CANCELLED, Failed("down"), CANCELLED, RELEASE)
  )

  cases.foreach { (step, status, outcome, expectedStatus, expectedStep) =>
    test(s"$step / $status + $outcome -> $expectedStatus / $expectedStep"):
      val next = Saga.decide(order(step, status), outcome)
      assertEquals((next.status, next.step), (expectedStatus, expectedStep))
  }

  test("a reservation keeps the price it returned"):
    assertEquals(
      Saga.decide(order(RESERVE), Reserved(BigDecimal("9.99"), "PLN")).price,
      Some(BigDecimal("9.99") -> "PLN")
    )

  test("an unknown payment outcome is never compensated, however long it stays unknown"):
    val next = Saga.decide(order(CHECK_PAYMENT, PAYMENT_UNKNOWN, attempts = 1000), Failed("down"))
    assertEquals((next.status, next.step), (PAYMENT_UNKNOWN, CHECK_PAYMENT))
    assert(next.retry.isDefined)

  test("reserve is retried, then cancelled and released when Listings keeps failing"):
    assertEquals(Saga.decide(order(RESERVE, attempts = 0), Failed("x")).step, RESERVE)
    val last = Saga.decide(order(RESERVE, attempts = Saga.MaxReserveAttempts - 1), Failed("x"))
    assertEquals((last.status, last.step, last.retry), (CANCELLED, RELEASE, None))

  test("transient failures retry the same step"):
    List(MARK_SOLD, RELEASE).foreach(s => assert(Saga.decide(order(s), Failed("x")).retry.isDefined))

  test("impossible outcomes are bugs"):
    intercept[IllegalStateException](Saga.decide(order(MARK_SOLD), Charged))
