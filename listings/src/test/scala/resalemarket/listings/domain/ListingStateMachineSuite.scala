package resalemarket.listings.domain

import munit.FunSuite
import resalemarket.listings.domain.Decision.*
import resalemarket.listings.domain.ListingCommand.*
import resalemarket.listings.domain.ListingError.*
import resalemarket.listings.domain.ListingState.*
import resalemarket.listings.domain.ListingStatus.*
import resalemarket.listings.domain.ListingStateMachine.decide

import java.util.UUID

class ListingStateMachineSuite extends FunSuite:

  private val order = UUID.randomUUID()
  private val other = UUID.randomUUID()

  private val cases: List[(ListingState, ListingCommand, Either[ListingError, Decision])] = List(
    (Available, Reserve(order), Right(Transition(Reserved(order)))),
    (Reserved(order), Reserve(order), Right(AlreadyApplied)),
    (Reserved(other), Reserve(order), Left(NotAvailable(RESERVED))),
    (Sold(order), Reserve(order), Left(NotAvailable(SOLD))),
    (Sold(other), Reserve(order), Left(NotAvailable(SOLD))),
    (Reserved(order), Release(order), Right(Transition(Available))),
    (Available, Release(order), Right(AlreadyApplied)),
    (Reserved(other), Release(order), Left(NotReservedByOrder(RESERVED))),
    (Sold(order), Release(order), Left(NotReservedByOrder(SOLD))),
    (Reserved(order), MarkSold(order), Right(Transition(Sold(order)))),
    (Sold(order), MarkSold(order), Right(AlreadyApplied)),
    (Available, MarkSold(order), Left(NotReservedByOrder(AVAILABLE))),
    (Reserved(other), MarkSold(order), Left(NotReservedByOrder(RESERVED))),
    (Sold(other), MarkSold(order), Left(NotReservedByOrder(SOLD)))
  )

  cases.foreach { case (state, command, expected) =>
    test(s"$command on $state -> $expected"):
      assertEquals(decide(state, command), expected)
  }

  test("applying a transition and repeating the command is idempotent"):
    List(Reserve(order), Release(order), MarkSold(order)).foreach { command =>
      val (from, to) = ListingStateMachine.transition(command)
      assertEquals(decide(from, command), Right(Transition(to)))
      assertEquals(decide(to, command), Right(AlreadyApplied))
    }

  test("SOLD is terminal: no command leaves it"):
    for
      sold    <- List(Sold(order), Sold(other))
      command <- List(Reserve(order), Release(order), MarkSold(order))
    do assert(!decide(sold, command).exists(_.isInstanceOf[Transition]), s"$command on $sold")

  test("only AVAILABLE listings can be edited"):
    assertEquals(ListingStateMachine.canEdit(Available), Right(()))
    assertEquals(ListingStateMachine.canEdit(Reserved(order)), Left(NotAvailable(RESERVED)))
    assertEquals(ListingStateMachine.canEdit(Sold(order)), Left(NotAvailable(SOLD)))

  test("database row maps only to consistent states"):
    assertEquals(ListingState.from(AVAILABLE, None), Right(Available))
    assertEquals(ListingState.from(RESERVED, Some(order)), Right(Reserved(order)))
    assert(ListingState.from(AVAILABLE, Some(order)).isLeft)
    assert(ListingState.from(SOLD, None).isLeft)
