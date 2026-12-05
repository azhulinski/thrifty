package resalemarket.orders.clients

import cats.effect.IO
import cats.effect.std.Random
import io.circe.{Decoder, Json}
import io.circe.syntax.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.client.Client
import org.typelevel.ci.*
import pureconfig.ConfigReader
import resalemarket.common.{Backoff, Retry}
import resalemarket.orders.domain.StepOutcome

import java.util.UUID
import scala.concurrent.duration.*

/** `timeout` applies per attempt; `maxAttempts` only to calls that are safe to repeat. */
final case class ClientConfig(baseUrl: String, timeout: FiniteDuration, maxAttempts: Int) derives ConfigReader

final class UnexpectedResponse(status: Status) extends RuntimeException(s"unexpected response status $status")

private[clients] final class HttpCalls(client: Client[IO], config: ClientConfig, random: Random[IO]):
  private val base    = Uri.unsafeFromString(config.baseUrl)
  private val backoff = Backoff(100.millis, 2.seconds)

  def uri(path: String): Uri = base.withPath(Uri.Path.unsafeFromString(path))

  def once[A](req: Request[IO], correlationId: String)(handle: Response[IO] => IO[A]): IO[A] =
    client.run(req.putHeaders(Header.Raw(ci"X-Correlation-Id", correlationId))).use(handle).timeout(config.timeout)

  def idempotent[A](req: Request[IO], correlationId: String)(handle: Response[IO] => IO[A]): IO[A] =
    Retry.limited(once(req, correlationId)(handle), config.maxAttempts, backoff, random)

/** Listings commands are idempotent per order id, so every call is retried. */
final class ListingsClient(client: Client[IO], config: ClientConfig, random: Random[IO]):
  private val http = HttpCalls(client, config, random)

  private final case class Price(price: BigDecimal, currency: String) derives Decoder

  private def command(listingId: UUID, name: String, orderId: UUID, correlationId: String)(
      handle: PartialFunction[Status, Response[IO] => IO[StepOutcome]]
  ): IO[StepOutcome] =
    val req = Request[IO](Method.POST, http.uri(s"/listings/$listingId/$name"))
      .withEntity(Json.obj("orderId" -> orderId.asJson))
    http.idempotent(req, correlationId) { r =>
      handle.applyOrElse(r.status, s => (_: Response[IO]) => IO.raiseError(UnexpectedResponse(s)))(r)
    }

  def reserve(listingId: UUID, orderId: UUID, correlationId: String): IO[StepOutcome] =
    command(listingId, "reserve", orderId, correlationId) {
      case Status.Ok                         => _.as[Price].map(p => StepOutcome.Reserved(p.price, p.currency))
      case Status.Conflict | Status.NotFound => _ => IO.pure(StepOutcome.ListingUnavailable)
    }

  def markSold(listingId: UUID, orderId: UUID, correlationId: String): IO[StepOutcome] =
    command(listingId, "mark-sold", orderId, correlationId) { case Status.Ok => _ => IO.pure(StepOutcome.Sold) }

  /** 409 means this order holds no reservation (never had one, or already released): nothing left to undo. */
  def release(listingId: UUID, orderId: UUID, correlationId: String): IO[StepOutcome] =
    command(listingId, "release", orderId, correlationId) { case Status.Ok | Status.Conflict | Status.NotFound =>
      _ => IO.pure(StepOutcome.Released)
    }

final class PaymentsClient(client: Client[IO], config: ClientConfig, random: Random[IO]):
  private val http = HttpCalls(client, config, random)

  private final case class Lookup(status: String) derives Decoder

  /** Sent once: on any doubt the saga looks the payment up instead of charging again. */
  def charge(key: String, amount: BigDecimal, currency: String, correlationId: String): IO[StepOutcome] =
    val req = Request[IO](Method.POST, http.uri("/payments"))
      .withEntity(Json.obj("amount" -> amount.asJson, "currency" -> currency.asJson))
      .putHeaders(Header.Raw(ci"Idempotency-Key", key))
    http
      .once(req, correlationId) { r =>
        IO.pure(r.status match
          case Status.Created | Status.Ok => StepOutcome.Charged
          case Status.PaymentRequired     => StepOutcome.Declined
          case _                          => StepOutcome.ChargeUnknown)
      }
      .handleError(_ => StepOutcome.ChargeUnknown)

  def lookup(key: String, correlationId: String): IO[StepOutcome] =
    http.idempotent(Request[IO](Method.GET, http.uri(s"/payments/$key")), correlationId) { r =>
      // only an explicit answer from the provider counts; anything else stays unknown
      r.attemptAs[Lookup].value.flatMap {
        case Right(Lookup("SUCCEEDED")) if r.status == Status.Ok       => IO.pure(StepOutcome.PaymentSucceeded)
        case Right(Lookup("FAILED")) if r.status == Status.Ok          => IO.pure(StepOutcome.PaymentFailed)
        case Right(Lookup("NOT_FOUND")) if r.status == Status.NotFound => IO.pure(StepOutcome.PaymentNotFound)
        case Right(Lookup("PROCESSING")) => IO.raiseError(RuntimeException("payment still processing"))
        case _                           => IO.raiseError(UnexpectedResponse(r.status))
      }
    }
