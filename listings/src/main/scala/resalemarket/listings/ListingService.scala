package resalemarket.listings

import cats.effect.IO
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import resalemarket.listings.db.ListingSql
import resalemarket.listings.domain.*

import java.util.UUID

trait ListingService:
  def create(listing: NewListing): IO[Listing]
  def get(id: UUID): IO[Either[ListingError, Listing]]
  def list(query: ListingQuery): IO[Page[Listing]]
  def update(id: UUID, patch: ListingPatch): IO[Either[ListingError, Listing]]
  def execute(id: UUID, command: ListingCommand): IO[Either[ListingError, Listing]]

object ListingService:

  private val MaxAttempts = 3

  def apply(xa: Transactor[IO]): ListingService = new ListingService:

    def create(listing: NewListing): IO[Listing] =
      IO.randomUUID.flatMap(id => ListingSql.insert(id, listing).transact(xa))

    def get(id: UUID): IO[Either[ListingError, Listing]] =
      ListingSql.find(id).transact(xa).map(_.toRight(ListingError.NotFound))

    def list(query: ListingQuery): IO[Page[Listing]] =
      ListingSql.list(query.copy(limit = query.limit + 1)).transact(xa).map { rows =>
        val items = rows.take(query.limit)
        Page(items, Option.when(rows.sizeIs > query.limit)(Cursor.of(items.last)))
      }

    def update(id: UUID, patch: ListingPatch): IO[Either[ListingError, Listing]] =
      updateTx(id, patch, MaxAttempts).transact(xa)

    def execute(id: UUID, command: ListingCommand): IO[Either[ListingError, Listing]] =
      executeTx(id, command, MaxAttempts).transact(xa)

  /** Compare-and-set first; on a miss, re-read and let the state machine classify the outcome. */
  private def executeTx(id: UUID, command: ListingCommand, attempts: Int): ConnectionIO[Either[ListingError, Listing]] =
    val (from, to) = ListingStateMachine.transition(command)
    ListingSql.compareAndSet(id, from, to).flatMap {
      case Some(updated) => updated.asRight[ListingError].pure[ConnectionIO]
      case None          =>
        ListingSql.find(id).flatMap {
          case None          => ListingError.NotFound.asLeft[Listing].pure[ConnectionIO]
          case Some(current) =>
            ListingStateMachine.decide(current.state, command) match
              case Left(error)                    => error.asLeft[Listing].pure[ConnectionIO]
              case Right(Decision.AlreadyApplied) => current.asRight[ListingError].pure[ConnectionIO]
              case Right(Decision.Transition(_))  => retry(attempts)(executeTx(id, command, attempts - 1))
        }
    }

  private def updateTx(id: UUID, patch: ListingPatch, attempts: Int): ConnectionIO[Either[ListingError, Listing]] =
    ListingSql.updateIfAvailable(id, patch).flatMap {
      case Some(updated) => updated.asRight[ListingError].pure[ConnectionIO]
      case None          =>
        ListingSql.find(id).flatMap {
          case None          => ListingError.NotFound.asLeft[Listing].pure[ConnectionIO]
          case Some(current) =>
            ListingStateMachine.canEdit(current.state) match
              case Left(error) => error.asLeft[Listing].pure[ConnectionIO]
              case Right(_)    => retry(attempts)(updateTx(id, patch, attempts - 1))
        }
    }

  private def retry[A](attempts: Int)(next: => ConnectionIO[A]): ConnectionIO[A] =
    if attempts > 1 then next
    else IllegalStateException("listing kept changing concurrently").raiseError[ConnectionIO, A]
