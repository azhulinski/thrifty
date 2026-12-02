package resalemarket.listings.db

import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import resalemarket.listings.domain.*

import java.time.Instant
import java.util.UUID

object ListingSql:

  given Meta[ListingStatus] = Meta[String].timap(ListingStatus.valueOf)(_.toString)

  private final case class Row(
      id: UUID,
      sellerId: UUID,
      title: String,
      description: String,
      price: BigDecimal,
      currency: String,
      status: ListingStatus,
      reservedByOrder: Option[UUID],
      version: Long,
      createdAt: Instant,
      updatedAt: Instant
  ):
    def toListing: Listing =
      val state = ListingState.from(status, reservedByOrder).fold(e => throw IllegalStateException(e), identity)
      Listing(id, sellerId, title, description, price, currency, state, version, createdAt, updatedAt)

  private val columns =
    fr"id, seller_id, title, description, price, currency, status, reserved_by_order, version, created_at, updated_at"

  def insert(id: UUID, n: NewListing): ConnectionIO[Listing] =
    (sql"""insert into listings (id, seller_id, title, description, price, currency, status)
           values ($id, ${n.sellerId}, ${n.title}, ${n.description}, ${n.price}, ${n.currency},
                   ${ListingStatus.AVAILABLE})
           returning """ ++ columns).query[Row].unique.map(_.toListing)

  def find(id: UUID): ConnectionIO[Option[Listing]] =
    (fr"select" ++ columns ++ fr"from listings where id = $id").query[Row].option.map(_.map(_.toListing))

  def compareAndSet(id: UUID, from: ListingState, to: ListingState): ConnectionIO[Option[Listing]] =
    (sql"""update listings
           set status = ${to.status}, reserved_by_order = ${to.reservedBy}::uuid,
               version = version + 1, updated_at = now()
           where id = $id
             and status = ${from.status}
             and reserved_by_order is not distinct from ${from.reservedBy}::uuid
           returning """ ++ columns).query[Row].option.map(_.map(_.toListing))

  def updateIfAvailable(id: UUID, p: ListingPatch): ConnectionIO[Option[Listing]] =
    (sql"""update listings
           set title       = coalesce(${p.title}::text, title),
               description = coalesce(${p.description}::text, description),
               price       = coalesce(${p.price}::numeric, price),
               currency    = coalesce(${p.currency}::text, currency),
               version = version + 1, updated_at = now()
           where id = $id and status = ${ListingStatus.AVAILABLE}
           returning """ ++ columns).query[Row].option.map(_.map(_.toListing))

  def list(q: ListingQuery): ConnectionIO[List[Listing]] =
    val filters = Fragments.whereAndOpt(
      q.sellerId.map(s => fr"seller_id = $s"),
      q.status.map(s => fr"status = $s"),
      q.after.map(c => fr"(created_at, id) < (${c.createdAt}, ${c.id})")
    )
    (fr"select" ++ columns ++ fr"from listings" ++ filters ++ fr"order by created_at desc, id desc limit ${q.limit}")
      .query[Row]
      .to[List]
      .map(_.map(_.toListing))
