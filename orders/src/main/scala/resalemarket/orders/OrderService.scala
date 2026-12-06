package resalemarket.orders

import cats.effect.IO
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import doobie.util.transactor.Strategy
import resalemarket.common.CorrelationId
import resalemarket.common.outbox.Outbox
import resalemarket.orders.db.OrderSql
import resalemarket.orders.domain.*

import java.util.UUID

trait OrderService:
  /** Creates a `PENDING` order for the saga worker, or returns the order already created with this key. */
  def checkout(key: String, req: CheckoutRequest)(using CorrelationId): IO[Either[CheckoutError, Order]]
  def get(id: UUID): IO[Option[Order]]

object OrderService:

  def apply(xa: Transactor[IO], outboxTable: String = "outbox"): OrderService = new OrderService:

    // a single-row read needs no transaction: autocommit makes each status poll one round trip instead of three
    private val reads = Transactor.strategy.set(xa, Strategy.void)

    def checkout(key: String, req: CheckoutRequest)(using cid: CorrelationId): IO[Either[CheckoutError, Order]] =
      (IO.randomUUID, IO.randomUUID).flatMapN { (id, eventId) =>
        val tx = OrderSql.insert(id, key, req, cid.value).flatMap {
          case Some(created) =>
            Outbox.insert(outboxTable, OrderEvent.envelope(created, eventId)).as(created.asRight[CheckoutError])
          // a conflicting insert waits for the other transaction, so the existing row is visible here
          case None =>
            OrderSql.findByKey(key).map {
              case Some(o) if o.listingId == req.listingId && o.buyerId == req.buyerId => o.asRight
              case Some(o) => CheckoutError.KeyReusedWithDifferentBody(o).asLeft
              case None    => throw IllegalStateException(s"Order with idempotency key $key vanished")
            }
        }
        tx.transact(xa)
      }

    def get(id: UUID): IO[Option[Order]] = OrderSql.find(id).transact(reads)
