package resalemarket.listings.db

import cats.syntax.foldable.*
import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import resalemarket.listings.domain.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

object OrderViewSql:

  given Meta[OrderStatus] = Meta[String].timap(OrderStatus.valueOf)(_.toString)

  private def rank(column: Fragment): Fragment =
    fr"(case" ++ column ++ OrderStatus.values.toList.foldMap(s => fr"when ${s.toString} then ${s.rank}") ++ fr"end)"

  /** Inserts, or moves an existing order forward; an event that would move it back is ignored. */
  def upsert(view: OrderView, occurredAt: Instant): ConnectionIO[Int] =
    (sql"""insert into order_view (order_id, listing_id, status, correlation_id, occurred_at)
           values (${view.orderId}, ${view.listingId}, ${view.status}, ${view.correlationId}, $occurredAt)
           on conflict (order_id) do update
           set status = excluded.status, correlation_id = excluded.correlation_id,
               occurred_at = excluded.occurred_at, updated_at = now()
           where """ ++ rank(fr"order_view.status") ++ fr"<" ++ rank(fr"excluded.status")).update.run

  def find(orderId: UUID): ConnectionIO[Option[OrderView]] =
    sql"select order_id, listing_id, status, correlation_id from order_view where order_id = $orderId"
      .query[OrderView]
      .option

  /** Reservations older than `age`, oldest first, after the keyset `after`, with the reserving order if known. */
  def stuck(age: FiniteDuration, after: Option[(Instant, UUID)], limit: Int): ConnectionIO[List[StuckReservation]] =
    val keyset = after.fold(Fragment.empty)((at, id) => fr"and (l.updated_at, l.id) > ($at, $id)")
    (sql"""select l.id, l.reserved_by_order, l.updated_at, v.order_id, v.listing_id, v.status, v.correlation_id
           from listings l left join order_view v on v.order_id = l.reserved_by_order
           where l.status = 'RESERVED' and l.updated_at < now() - make_interval(secs => ${age.toMillis / 1000.0})
           """ ++ keyset ++ fr"order by l.updated_at, l.id limit $limit")
      .query[(UUID, UUID, Instant, Option[OrderView])]
      .map((listing, order, since, view) => StuckReservation(listing, order, since, view))
      .to[List]
