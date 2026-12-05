package resalemarket.feed.db

import cats.effect.IO
import fs2.{Chunk, Stream}
import resalemarket.feed.DynamoDb.call
import resalemarket.feed.db.Attributes.*
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient
import software.amazon.awssdk.services.dynamodb.model.*

import java.time.Instant
import java.util.UUID
import scala.jdk.CollectionConverters.*

/** Table keyed by (`sellerId`, `followerId`): the hot path is "all followers of a seller" for fan-out. */
final class FollowsRepository(client: DynamoDbAsyncClient, table: String, pageSize: Int = 1000):

  /** Idempotent: following twice leaves one item. */
  def follow(follower: UUID, seller: UUID, at: Instant): IO[Unit] =
    val follow = item(
      "sellerId"   -> s(seller.toString),
      "followerId" -> s(follower.toString),
      "followedAt" -> s(at.toString)
    )
    call(client.putItem(PutItemRequest.builder().tableName(table).item(follow).build())).void

  /** Idempotent: unfollowing someone not followed is a no-op. */
  def unfollow(follower: UUID, seller: UUID): IO[Unit] =
    val key = item("sellerId" -> s(seller.toString), "followerId" -> s(follower.toString))
    call(client.deleteItem(DeleteItemRequest.builder().tableName(table).key(key).build())).void

  /** Pages through the seller's followers; a page is fetched only when the previous one has been consumed. */
  def followers(seller: UUID): Stream[IO, UUID] =
    def page(start: Option[Item]): IO[(List[UUID], Option[Option[Item]])] =
      val request = QueryRequest
        .builder()
        .tableName(table)
        .keyConditionExpression("sellerId = :s")
        .expressionAttributeValues(item(":s" -> s(seller.toString)))
        .projectionExpression("followerId")
        .limit(pageSize)
      start.foreach(request.exclusiveStartKey)
      call(client.query(request.build())).flatMap { r =>
        val ids = r.items().asScala.toList.traverseUuids
        IO.fromEither(ids.left.map(IllegalStateException(_)))
          .map(ids => ids -> Option(r.lastEvaluatedKey()).filterNot(_.isEmpty).map(Some(_)))
      }
    Stream.unfoldLoopEval(Option.empty[Item])(page).flatMap(ids => Stream.chunk(Chunk.from(ids)))

  extension (items: List[Item])
    private def traverseUuids: Either[String, List[UUID]] =
      items.foldRight(Right(Nil): Either[String, List[UUID]])((i, acc) =>
        acc.flatMap(l => i.uuid("followerId").map(_ :: l))
      )
