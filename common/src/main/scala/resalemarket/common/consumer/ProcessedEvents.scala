package resalemarket.common.consumer

import doobie.*
import doobie.implicits.*
import doobie.postgres.implicits.*
import resalemarket.common.db.Sql.ident
import resalemarket.common.events.EventEnvelope

import scala.concurrent.duration.FiniteDuration

/** Ids of applied events, written in the same transaction as the change they caused. */
object ProcessedEvents:

  /** `false` if the event was already applied. A concurrent insert of the same id waits for the other transaction: if
    * it commits this returns `false`, if it rolls back this one proceeds.
    */
  def markNew(table: String, e: EventEnvelope): ConnectionIO[Boolean] =
    (fr"insert into" ++ ident(table) ++ fr"(event_id, event_type) values (${e.eventId}, ${e.eventType})" ++
      fr"on conflict (event_id) do nothing").update.run.map(_ == 1)

  def deleteBefore(table: String, retention: FiniteDuration, limit: Int): ConnectionIO[Int] =
    (fr"delete from" ++ ident(table) ++ fr"where event_id in (select event_id from" ++ ident(table) ++
      fr"where processed_at < now() - make_interval(secs => ${retention.toSeconds.toDouble}) limit $limit)").update.run
