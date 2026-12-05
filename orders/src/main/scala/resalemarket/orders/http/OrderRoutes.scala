package resalemarket.orders.http

import cats.effect.IO
import io.circe.{Codec, Decoder, Encoder}
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.http4s.headers.Location
import org.typelevel.ci.*
import resalemarket.common.CorrelationId
import resalemarket.common.http.ProblemDetails
import resalemarket.common.http.ProblemDetails.decodeOrProblem
import resalemarket.orders.OrderService
import resalemarket.orders.domain.*

import java.time.Instant
import java.util.UUID
import scala.util.Try

object OrderJson:
  given Encoder[OrderStatus] = Encoder.encodeString.contramap(_.toString)
  given Decoder[OrderStatus] = Decoder.decodeString.emapTry(s => Try(OrderStatus.valueOf(s)))
  given Encoder[SagaStep]    = Encoder.encodeString.contramap(_.toString)
  given Decoder[SagaStep]    = Decoder.decodeString.emapTry(s => Try(SagaStep.valueOf(s)))

  final case class CheckoutBody(listingId: UUID, buyerId: UUID) derives Codec.AsObject

  final case class OrderResponse(
      id: UUID,
      listingId: UUID,
      buyerId: UUID,
      status: OrderStatus,
      sagaStep: SagaStep,
      amount: Option[BigDecimal],
      currency: Option[String],
      lastError: Option[String],
      createdAt: Instant,
      updatedAt: Instant
  ) derives Codec.AsObject

  object OrderResponse:
    def from(o: Order): OrderResponse =
      OrderResponse(
        o.id,
        o.listingId,
        o.buyerId,
        o.status,
        o.step,
        o.amount,
        o.currency,
        o.lastError,
        o.createdAt,
        o.updatedAt
      )

object OrderRoutes:
  import OrderJson.*

  val IdempotencyKey: CIString = ci"Idempotency-Key"
  private val MaxKeyLength     = 200

  def apply(service: OrderService): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case req @ POST -> Root / "checkout" =>
        req.headers.get(IdempotencyKey).map(_.head.value.trim) match
          case Some(key) if key.nonEmpty && key.length <= MaxKeyLength =>
            req.decodeOrProblem[CheckoutBody] { body =>
              CorrelationId.within(req)(service.checkout(key, CheckoutRequest(body.listingId, body.buyerId))).flatMap {
                case Right(order) =>
                  Accepted(OrderResponse.from(order), Location(Uri.unsafeFromString(s"/orders/${order.id}")))
                case Left(CheckoutError.KeyReusedWithDifferentBody(existing)) =>
                  ProblemDetails(
                    "idempotency-key-reused",
                    "Idempotency-Key was already used with a different request",
                    Status.UnprocessableContent,
                    Some(s"The key belongs to order ${existing.id}")
                  ).response
              }
            }
          case _ =>
            ProblemDetails.validation(List(s"Idempotency-Key header is required (1-$MaxKeyLength characters)")).response

      case GET -> Root / "orders" / UUIDVar(id) =>
        service.get(id).flatMap {
          case Some(order) => Ok(OrderResponse.from(order))
          case None        => ProblemDetails.notFound(s"Order $id not found").response
        }
    }
