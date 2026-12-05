package resalemarket.feed.domain

import munit.FunSuite

import java.time.Instant
import java.util.UUID

class SortKeySuite extends FunSuite:

  private val id = UUID.fromString("00000000-0000-0000-0000-000000000001")

  test("sort keys order by time as plain text, also where Instant.toString would not"):
    val times = List(
      "2026-12-01T10:00:00Z",
      "2026-12-01T10:00:00.5Z",
      "2026-12-01T10:00:01Z",
      "2026-12-01T10:00:00.000001Z"
    ).map(Instant.parse)
    assertEquals(times.sortBy(SortKey.of(_, id)), times.sorted)
    assertNotEquals(times.sortBy(_.toString), times.sorted) // the reason for the fixed-width format

  test("cursors round-trip, and anything that is not a sort key is rejected"):
    val key = SortKey.of(Instant.parse("2026-12-01T10:00:00Z"), id)
    assertEquals(FeedCursor.decode(FeedCursor.encode(key)), Some(key))
    assertEquals(FeedCursor.decode(FeedCursor.encode("userId#something")), None)
    assertEquals(FeedCursor.decode("%%%"), None)
