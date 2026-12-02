package resalemarket.listings.domain

import munit.FunSuite

import java.time.Instant
import java.util.UUID

class CursorSuite extends FunSuite:

  test("round trip keeps microsecond precision"):
    val cursor = Cursor(Instant.parse("2026-12-02T08:30:00.123456Z"), UUID.randomUUID())
    assertEquals(Cursor.decode(cursor.encode), Right(cursor))

  test("garbage is rejected"):
    assert(Cursor.decode("not-a-cursor").isLeft)
    assert(Cursor.decode("").isLeft)
