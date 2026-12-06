package resalemarket.common.outbox

import cats.data.NonEmptyList
import cats.syntax.functor.*
import doobie.*
import doobie.implicits.*
import resalemarket.common.db.Sql.ident
import doobie.postgres.implicits.*
import io.circe.parser.parse
import resalemarket.common.events.EventEnvelope

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.FiniteDuration

final case class OutboxRow(seq: Long, envelope: EventEnvelope)

object Outbox:

  /** Call after the aggregate row is updated in the same transaction: its row lock makes `seq` follow commit order. */
  def insert(table: String, e: EventEnvelope): ConnectionIO[Unit] =
    (fr"insert into" ++ ident(table) ++
      fr"""(id, aggregate_id, event_type, schema_version, correlation_id, payload, created_at)
           values (${e.eventId}, ${e.aggregateId}, ${e.eventType}, ${e.schemaVersion}, ${e.correlationId},
                   ${e.payload.noSpaces}::jsonb, ${e.occurredAt})""").update.run.void

  private[outbox] def lockBatch(table: String, size: Int): ConnectionIO[List[OutboxRow]] =
    (fr"""select seq, id, event_type, schema_version, aggregate_id, created_at, correlation_id, payload::text
          from""" ++ ident(table) ++
      fr"where published_at is null order by seq limit $size for update skip locked")
      .query[(Long, UUID, String, Int, UUID, Instant, String, String)]
      .to[List]
      .map(_.map { case (seq, id, tpe, ver, agg, at, cid, payload) =>
        OutboxRow(seq, EventEnvelope(id, tpe, ver, agg, at, cid, parse(payload).fold(throw _, identity)))
      })

  /** Plain read: also sees rows that other relays have locked but not yet marked published. */
  private[outbox] def unpublished(table: String, aggregates: NonEmptyList[UUID]): ConnectionIO[List[(UUID, Long)]] =
    (fr"select aggregate_id, seq from" ++ ident(table) ++
      fr"where published_at is null and" ++ Fragments.in(fr"aggregate_id", aggregates)).query[(UUID, Long)].to[List]

  /** Unpublished rows and the age in seconds of the oldest (0 when none); uses the partial unpublished index. */
  def backlog(table: String): ConnectionIO[(Long, Double)] =
    (fr"select count(*), coalesce(extract(epoch from now() - min(created_at)), 0)::float8 from" ++ ident(table) ++
      fr"where published_at is null").query[(Long, Double)].unique

  private[outbox] def markPublished(table: String, seqs: NonEmptyList[Long]): ConnectionIO[Int] =
    (fr"update" ++ ident(table) ++ fr"set published_at = now() where" ++ Fragments.in(fr"seq", seqs)).update.run

  private[outbox] def deletePublishedBefore(table: String, retention: FiniteDuration, limit: Int): ConnectionIO[Int] =
    (fr"delete from" ++ ident(table) ++ fr"where seq in (select seq from" ++ ident(table) ++
      fr"where published_at < now() - make_interval(secs => ${retention.toSeconds.toDouble}) limit $limit)").update.run

  /** Rows that can go out now without overtaking an earlier event of the same aggregate held by another relay. Rows of
    * an aggregate are kept only while they precede that aggregate's first unpublished row outside this batch.
    */
  def publishable(batch: List[OutboxRow], unpublished: List[(UUID, Long)]): List[OutboxRow] =
    val mine         = batch.iterator.map(_.seq).toSet
    val firstForeign = unpublished.filterNot((_, seq) => mine(seq)).groupMapReduce(_._1)(_._2)(math.min)
    batch.filter(r => firstForeign.get(r.envelope.aggregateId).forall(r.seq < _)).sortBy(_.seq)
