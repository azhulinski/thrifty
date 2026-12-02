package resalemarket.listings.domain

import resalemarket.listings.domain.ListingState.*

import java.util.UUID

enum ListingCommand:
  case Reserve(orderId: UUID)
  case Release(orderId: UUID)
  case MarkSold(orderId: UUID)

enum Decision:
  case Transition(to: ListingState)
  case AlreadyApplied

enum ListingError:
  case NotFound
  case NotAvailable(current: ListingStatus)
  case NotReservedByOrder(current: ListingStatus)

object ListingStateMachine:
  import ListingCommand.*

  /** The single allowed (from, to) transition per command. `from` is also the compare-and-set precondition in SQL. */
  def transition(command: ListingCommand): (ListingState, ListingState) = command match
    case Reserve(orderId)  => (Available, Reserved(orderId))
    case Release(orderId)  => (Reserved(orderId), Available)
    case MarkSold(orderId) => (Reserved(orderId), Sold(orderId))

  /** Idempotency rule: a command whose target state is already the current state succeeds without a change. */
  def decide(state: ListingState, command: ListingCommand): Either[ListingError, Decision] =
    val (from, to) = transition(command)
    if state == from then Right(Decision.Transition(to))
    else if state == to then Right(Decision.AlreadyApplied)
    else
      Left(command match
        case Reserve(_) => ListingError.NotAvailable(state.status)
        case _          => ListingError.NotReservedByOrder(state.status))

  def canEdit(state: ListingState): Either[ListingError, Unit] =
    Either.cond(state == Available, (), ListingError.NotAvailable(state.status))
