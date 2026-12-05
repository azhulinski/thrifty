package resalemarket.feed.domain

import java.nio.charset.StandardCharsets.UTF_8
import java.time.format.DateTimeFormatter
import java.time.{Instant, ZoneOffset}
import java.util.{Base64, UUID}
import scala.util.Try

enum FeedItemKind:
  case NEW_LISTING, SOLD

final case class FeedItem(
    userId: UUID,
    eventId: UUID,
    kind: FeedItemKind,
    listingId: UUID,
    sellerId: UUID,
    title: Option[String],
    price: BigDecimal,
    currency: String,
    occurredAt: Instant,
    expiresAt: Instant
):
  def sortKey: String = SortKey.of(occurredAt, eventId)

/** `<UTC time, fixed width>#<eventId>`: sorts by time as plain text, and is derived only from the event, so writing the
  * same event again overwrites the same item. `Instant.toString` would not do: it drops trailing zeros, and "…:00Z"
  * sorts after "…:00.5Z".
  */
object SortKey:
  private val Format  = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC)
  private val Pattern = """\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z#[0-9a-f-]{36}""".r

  def of(at: Instant, eventId: UUID): String = s"${Format.format(at)}#$eventId"

  def isValid(key: String): Boolean = Pattern.matches(key)

/** Opaque page cursor: the sort key of the last item returned. */
object FeedCursor:
  def encode(sortKey: String): String = Base64.getUrlEncoder.withoutPadding.encodeToString(sortKey.getBytes(UTF_8))

  def decode(cursor: String): Option[String] =
    Try(String(Base64.getUrlDecoder.decode(cursor), UTF_8)).toOption.filter(SortKey.isValid)

final case class FeedPage(items: List[FeedItem], nextCursor: Option[String])
