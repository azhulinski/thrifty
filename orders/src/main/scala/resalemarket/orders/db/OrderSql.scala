package resalemarket.orders.db

import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import resalemarket.orders.domain.*

import java.util.UUID
import scala.concurrent.duration.FiniteDuration

object OrderSql:

  given Meta[OrderStatus] = Meta[String].timap(OrderStatus.valueOf)(_.toString)
  given Meta[SagaStep]    = Meta[String].timap(SagaStep.valueOf)(_.toString)

  private val columns =
    fr"""id, idempotency_key, listing_id, buyer_id, amount, currency, status, saga_step, attempts, last_error,
         correlation_id, version, created_at, updated_at"""

  private def secs(d: FiniteDuration): Double = d.toMillis / 1000.0

  /** `None` when the key already exists (possibly committed by a concurrent checkout a moment ago). */
  def insert(id: UUID, key: String, req: CheckoutRequest, correlationId: String): ConnectionIO[Option[Order]] =
    (sql"""insert into orders (id, idempotency_key, listing_id, buyer_id, status, saga_step, correlation_id)
           values ($id, $key, ${req.listingId}, ${req.buyerId}, ${OrderStatus.PENDING}, ${SagaStep.RESERVE},
                   $correlationId)
           on conflict (idempotency_key) do nothing
           returning """ ++ columns).query[Order].option

  def find(id: UUID): ConnectionIO[Option[Order]] =
    (fr"select" ++ columns ++ fr"from orders where id = $id").query[Order].option

  def findByKey(key: String): ConnectionIO[Option[Order]] =
    (fr"select" ++ columns ++ fr"from orders where idempotency_key = $key").query[Order].option

  /** Leases due, unfinished orders; a crashed worker's lease simply expires. */
  def claim(limit: Int, lease: FiniteDuration): ConnectionIO[List[Order]] =
    (sql"""update orders set locked_until = now() + make_interval(secs => ${secs(lease)})
           where id in (
             select id from orders
             where saga_step <> ${SagaStep.DONE} and next_attempt_at <= now()
               and (locked_until is null or locked_until < now())
             order by next_attempt_at
             limit $limit
             for update skip locked)
           returning """ ++ columns).query[Order].to[List]

  /** Saves a step result if nobody else has saved since `order` was read; `None` means the lease was lost. `lease`
    * renews it for the next step in the same claim; `None` releases it.
    */
  def save(
      order: Order,
      next: Next,
      attempts: Int,
      delay: FiniteDuration,
      lease: Option[FiniteDuration]
  ): ConnectionIO[Option[Order]] =
    val (amount, currency) = next.price.fold((order.amount, order.currency))((p, c) => (Some(p), Some(c)))
    val lockedUntil        = lease.fold(fr"null")(l => fr"now() + make_interval(secs => ${secs(l)})")
    (sql"""update orders
           set status = ${next.status}, saga_step = ${next.step}, amount = $amount, currency = $currency,
               attempts = $attempts, last_error = ${next.retry},
               next_attempt_at = now() + make_interval(secs => ${secs(delay)}),
               locked_until = """ ++ lockedUntil ++ fr""",
               version = version + 1, updated_at = now()
           where id = ${order.id} and version = ${order.version}
           returning """ ++ columns).query[Order].option

  /** Unfinished orders by status, for the open-orders gauge. */
  def openByStatus: ConnectionIO[Map[OrderStatus, Long]] =
    sql"select status, count(*) from orders where saga_step <> ${SagaStep.DONE} group by status"
      .query[(OrderStatus, Long)]
      .to[List]
      .map(_.toMap)
