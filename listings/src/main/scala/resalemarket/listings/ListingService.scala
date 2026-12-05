package resalemarket.listings

import cats.effect.IO
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import resalemarket.common.CorrelationId
import resalemarket.common.outbox.Outbox
import resalemarket.listings.db.ListingSql
import resalemarket.listings.domain.*

import java.util.UUID

trait ListingService:
  def create(listing: NewListing)(using CorrelationId): IO[Listing]
  def get(id: UUID): IO[Either[ListingError, Listing]]
  def list(query: ListingQuery): IO[Page[Listing]]
  def update(id: UUID, patch: ListingPatch)(using CorrelationId): IO[Either[ListingError, Listing]]
  def execute(id: UUID, command: ListingCommand)(using CorrelationId): IO[Either[ListingError, Executed]]

/** `changed` is false when the command had already been applied (an idempotent repeat). */
final case class Executed(listing: Listing, changed: Boolean)

object ListingService:

  private val MaxAttempts = 3

  /** Every successful change writes its event to `outboxTable` in the same transaction; idempotent repeats write none.
    */
  def apply(xa: Transactor[IO], outboxTable: String = "outbox"): ListingService = new ListingService:

    private def publish(event: ListingEvent, eventId: UUID)(using cid: CorrelationId): ConnectionIO[Unit] =
      Outbox.insert(outboxTable, ListingEvent.envelope(event, eventId, cid))

    def create(listing: NewListing)(using CorrelationId): IO[Listing] =
      (IO.randomUUID, IO.randomUUID).flatMapN { (id, eventId) =>
        ListingSql.insert(id, listing).flatTap(l => publish(ListingEvent.created(l), eventId)).transact(xa)
      }

    def get(id: UUID): IO[Either[ListingError, Listing]] =
      ListingSql.find(id).transact(xa).map(_.toRight(ListingError.NotFound))

    def list(query: ListingQuery): IO[Page[Listing]] =
      ListingSql.list(query.copy(limit = query.limit + 1)).transact(xa).map { rows =>
        val items = rows.take(query.limit)
        Page(items, Option.when(rows.sizeIs > query.limit)(Cursor.of(items.last)))
      }

    def update(id: UUID, patch: ListingPatch)(using CorrelationId): IO[Either[ListingError, Listing]] =
      IO.randomUUID.flatMap { eventId =>
        updateTx(id, patch, MaxAttempts, l => publish(ListingEvent.updated(l), eventId)).transact(xa)
      }

    def execute(id: UUID, command: ListingCommand)(using CorrelationId): IO[Either[ListingError, Executed]] =
      IO.randomUUID.flatMap { eventId =>
        executeTx(id, command, MaxAttempts, l => publish(ListingEvent.transitioned(command, l), eventId)).transact(xa)
      }

  /** Compare-and-set first; on a miss, re-read and let the state machine classify the outcome. */
  private def executeTx(
      id: UUID,
      command: ListingCommand,
      attempts: Int,
      onChange: Listing => ConnectionIO[Unit]
  ): ConnectionIO[Either[ListingError, Executed]] =
    val (from, to) = ListingStateMachine.transition(command)
    ListingSql.compareAndSet(id, from, to).flatMap {
      case Some(updated) => onChange(updated).as(Executed(updated, changed = true).asRight[ListingError])
      case None          =>
        ListingSql.find(id).flatMap {
          case None          => ListingError.NotFound.asLeft[Executed].pure[ConnectionIO]
          case Some(current) =>
            ListingStateMachine.decide(current.state, command) match
              case Left(error)                    => error.asLeft[Executed].pure[ConnectionIO]
              case Right(Decision.AlreadyApplied) =>
                Executed(current, changed = false).asRight[ListingError].pure[ConnectionIO]
              case Right(Decision.Transition(_)) => retry(attempts)(executeTx(id, command, attempts - 1, onChange))
        }
    }

  private def updateTx(
      id: UUID,
      patch: ListingPatch,
      attempts: Int,
      onChange: Listing => ConnectionIO[Unit]
  ): ConnectionIO[Either[ListingError, Listing]] =
    ListingSql.updateIfAvailable(id, patch).flatMap {
      case Some(updated) => onChange(updated).as(updated.asRight[ListingError])
      case None          =>
        ListingSql.find(id).flatMap {
          case None          => ListingError.NotFound.asLeft[Listing].pure[ConnectionIO]
          case Some(current) =>
            ListingStateMachine.canEdit(current.state) match
              case Left(error) => error.asLeft[Listing].pure[ConnectionIO]
              case Right(_)    => retry(attempts)(updateTx(id, patch, attempts - 1, onChange))
        }
    }

  private def retry[A](attempts: Int)(next: => ConnectionIO[A]): ConnectionIO[A] =
    if attempts > 1 then next
    else IllegalStateException("listing kept changing concurrently").raiseError[ConnectionIO, A]
