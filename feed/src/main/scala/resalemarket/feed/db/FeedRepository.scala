package resalemarket.feed.db

import cats.effect.IO
import cats.syntax.all.*
import resalemarket.feed.DynamoDb.call
import resalemarket.feed.db.Attributes.*
import resalemarket.feed.domain.*
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.*

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Table keyed by (`userId`, `sk` = time#eventId); `expiresAt` (epoch seconds) is the TTL attribute. */
final class FeedRepository(client: DynamoDbAsyncClient, table: String):

  /** At most 25 items, the BatchWriteItem limit. A put with the same key overwrites, so writing an event twice leaves
    * one item. Unprocessed items (throttling) are retried a few times; if some remain, the call fails and the whole
    * event is retried by the consumer, which is safe for the same reason.
    */
  def putAll(items: List[FeedItem]): IO[Unit] =
    require(items.sizeIs <= 25, "BatchWriteItem takes at most 25 items")
    def write(requests: java.util.List[WriteRequest], attempt: Int): IO[Unit] =
      call(
        client.batchWriteItem(BatchWriteItemRequest.builder().requestItems(Map(table -> requests).asJava).build())
      ).flatMap { r =>
        val left = Option(r.unprocessedItems().get(table)).filterNot(_.isEmpty)
        left match
          case None                      => IO.unit
          case Some(rest) if attempt < 5 => IO.sleep((50L << attempt).millis) >> write(rest, attempt + 1)
          case Some(rest)                => IO.raiseError(IllegalStateException(s"${rest.size} feed items unprocessed"))
      }
    val requests =
      items.map(i => WriteRequest.builder().putRequest(PutRequest.builder().item(toItem(i)).build()).build())
    write(requests.asJava, 0).whenA(items.nonEmpty)

  /** Newest first. Reads one item more than asked to know whether another page exists. */
  def page(user: UUID, limit: Int, after: Option[String]): IO[FeedPage] =
    val request = QueryRequest
      .builder()
      .tableName(table)
      .keyConditionExpression("userId = :u")
      .expressionAttributeValues(item(":u" -> s(user.toString)))
      .scanIndexForward(false)
      .limit(limit + 1)
    after.foreach(sk => request.exclusiveStartKey(item("userId" -> s(user.toString), "sk" -> s(sk))))
    call(client.query(request.build())).flatMap { r =>
      IO.fromEither(r.items().asScala.toList.traverse(fromItem).left.map(IllegalStateException(_))).map { rows =>
        val items = rows.take(limit)
        FeedPage(items, Option.when(rows.sizeIs > limit)(FeedCursor.encode(items.last.sortKey)))
      }
    }

  private def toItem(i: FeedItem): Item =
    val fields = List(
      "userId"     -> s(i.userId.toString),
      "sk"         -> s(i.sortKey),
      "eventId"    -> s(i.eventId.toString),
      "kind"       -> s(i.kind.toString),
      "listingId"  -> s(i.listingId.toString),
      "sellerId"   -> s(i.sellerId.toString),
      "price"      -> n(i.price),
      "currency"   -> s(i.currency),
      "occurredAt" -> s(i.occurredAt.toString),
      "expiresAt"  -> n(i.expiresAt.getEpochSecond)
    ) ++ i.title.map("title" -> s(_))
    item(fields*)

  private def fromItem(a: Item): Either[String, FeedItem] =
    for
      user     <- a.uuid("userId")
      event    <- a.uuid("eventId")
      kind     <- a.str("kind").flatMap(k => Try(FeedItemKind.valueOf(k)).toEither.left.map(_ => s"unknown kind $k"))
      listing  <- a.uuid("listingId")
      seller   <- a.uuid("sellerId")
      price    <- a.num("price")
      currency <- a.str("currency")
      at       <- a.str("occurredAt").flatMap(t => Try(Instant.parse(t)).toEither.left.map(_ => s"bad time $t"))
      expires  <- a.num("expiresAt").map(e => Instant.ofEpochSecond(e.toLong))
    yield FeedItem(user, event, kind, listing, seller, a.strOpt("title"), price, currency, at, expires)
