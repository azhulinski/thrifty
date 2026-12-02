package resalemarket.listings.domain

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.{Base64, UUID}
import scala.util.Try

final case class Cursor(createdAt: Instant, id: UUID):
  def encode: String =
    Base64.getUrlEncoder.withoutPadding.encodeToString(s"$createdAt|$id".getBytes(UTF_8))

object Cursor:
  def decode(raw: String): Either[String, Cursor] =
    Try {
      val Array(ts, id) = String(Base64.getUrlDecoder.decode(raw), UTF_8).split('|'): @unchecked
      Cursor(Instant.parse(ts), UUID.fromString(id))
    }.toEither.left.map(_ => "Invalid cursor")

  def of(listing: Listing): Cursor = Cursor(listing.createdAt, listing.id)
