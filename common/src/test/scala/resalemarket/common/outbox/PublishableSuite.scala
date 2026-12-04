package resalemarket.common.outbox

import io.circe.Json
import munit.FunSuite
import resalemarket.common.events.EventEnvelope

import java.time.Instant
import java.util.UUID

class PublishableSuite extends FunSuite:

  private val a = UUID.randomUUID()
  private val b = UUID.randomUUID()

  private def row(seq: Long, agg: UUID) =
    OutboxRow(seq, EventEnvelope(UUID.randomUUID(), "Test", 1, agg, Instant.EPOCH, "c", Json.obj()))

  private def seqs(batch: List[OutboxRow], others: List[(UUID, Long)]) =
    Outbox.publishable(batch, batch.map(r => r.envelope.aggregateId -> r.seq) ++ others).map(_.seq)

  test("a batch with no foreign rows is published whole, in seq order"):
    assertEquals(seqs(List(row(3, a), row(1, a), row(2, b)), Nil), List(1L, 2L, 3L))

  test("rows behind an earlier row held by another relay wait"):
    assertEquals(seqs(List(row(5, a), row(6, b)), List(a -> 4L)), List(6L))

  test("rows before a later foreign row of the same aggregate still go"):
    assertEquals(seqs(List(row(1, a), row(3, a)), List(a -> 2L)), List(1L))

  test("foreign rows of other aggregates do not block"):
    assertEquals(seqs(List(row(5, a)), List(b -> 1L)), List(5L))
