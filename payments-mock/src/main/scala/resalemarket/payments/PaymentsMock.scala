package resalemarket.payments

import cats.effect.std.Random
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import io.circe.{Codec, Decoder, Encoder}
import io.circe.syntax.*
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.dsl.io.*
import org.typelevel.ci.*
import pureconfig.ConfigReader
import resalemarket.common.http.ProblemDetails
import resalemarket.common.http.ProblemDetails.decodeOrProblem

import scala.concurrent.duration.*
import scala.util.Try

/** How the fake provider misbehaves. A timeout records the charge when `timeoutCharges` is set (otherwise drops it) and
  * then holds the response for `hangFor`, longer than any client waits.
  */
final case class Behaviour(
    latency: FiniteDuration,
    failureRate: Double,
    timeoutRate: Double,
    timeoutCharges: Boolean,
    unavailable: Boolean,
    hangFor: FiniteDuration
) derives ConfigReader

object Behaviour:
  val reliable: Behaviour = Behaviour(Duration.Zero, 0.0, 0.0, timeoutCharges = true, unavailable = false, 30.seconds)

  /** Admin JSON uses milliseconds; circe has no duration codec. */
  final case class Json(
      latencyMs: Long,
      failureRate: Double,
      timeoutRate: Double,
      timeoutCharges: Boolean,
      unavailable: Boolean,
      hangForMs: Long
  ) derives Codec.AsObject:
    def toBehaviour: Behaviour =
      Behaviour(latencyMs.millis, failureRate, timeoutRate, timeoutCharges, unavailable, hangForMs.millis)

  def toJson(b: Behaviour): Json =
    Json(b.latency.toMillis, b.failureRate, b.timeoutRate, b.timeoutCharges, b.unavailable, b.hangFor.toMillis)

enum PaymentStatus:
  case PROCESSING, SUCCEEDED, FAILED, NOT_FOUND

object PaymentStatus:
  given Encoder[PaymentStatus] = Encoder.encodeString.contramap(_.toString)
  given Decoder[PaymentStatus] = Decoder.decodeString.emapTry(s => Try(PaymentStatus.valueOf(s)))

final case class ChargeRequest(amount: BigDecimal, currency: String) derives Codec.AsObject

final case class Payment(idempotencyKey: String, amount: BigDecimal, currency: String, status: PaymentStatus)
    derives Codec.AsObject

final class PaymentsMock private (
    behaviour: Ref[IO, Behaviour],
    payments: Ref[IO, Map[String, Payment]],
    requests: Ref[IO, Map[String, Int]],
    random: Random[IO]
):

  def setBehaviour(b: Behaviour): IO[Unit]       = behaviour.set(b)
  def updateBehaviour(f: Behaviour => Behaviour) = behaviour.update(f)
  def find(key: String): IO[Option[Payment]]     = payments.get.map(_.get(key))

  /** How many charge requests arrived per key, including replays: shows whether a client charged twice. */
  def requestCount(key: String): IO[Int] = requests.get.map(_.getOrElse(key, 0))

  val routes: HttpRoutes[IO] = HttpRoutes.of[IO] {
    case req @ POST -> Root / "payments" =>
      available {
        req.headers.get(PaymentsMock.IdempotencyKey).map(_.head.value).filter(_.nonEmpty) match
          case None      => ProblemDetails.validation(List("Idempotency-Key header is required")).response
          case Some(key) =>
            req.decodeOrProblem[ChargeRequest] { body =>
              requests.update(m => m.updated(key, m.getOrElse(key, 0) + 1)) >> charge(key, body)
            }
      }

    case GET -> Root / "payments" / key =>
      available {
        find(key).flatMap {
          case Some(p) => Ok(p)
          case None    => NotFound(io.circe.Json.obj("idempotencyKey" -> key.asJson, "status" -> "NOT_FOUND".asJson))
        }
      }

    case GET -> Root / "admin" / "behaviour" =>
      behaviour.get.flatMap(b => Ok(Behaviour.toJson(b)))

    case req @ PUT -> Root / "admin" / "behaviour" =>
      req.decodeOrProblem[Behaviour.Json](b => behaviour.set(b.toBehaviour) >> Ok(b))
  }

  private def available(response: IO[Response[IO]]): IO[Response[IO]] =
    behaviour.get.flatMap { b =>
      if b.unavailable then
        ProblemDetails("unavailable", "Payment provider unavailable", Status.ServiceUnavailable).response
      else response
    }

  /** The key is registered on receipt (as `PROCESSING`), so a lookup never answers NOT_FOUND for a charge in flight. */
  private def charge(key: String, body: ChargeRequest): IO[Response[IO]] =
    val processing = Payment(key, body.amount, body.currency, PaymentStatus.PROCESSING)
    payments.modify(m => m.get(key).fold((m.updated(key, processing), None))(p => (m, Some(p)))).flatMap {
      case Some(existing) if existing.amount != body.amount || existing.currency != body.currency =>
        ProblemDetails(
          "idempotency-key-reused",
          "Idempotency-Key reused with a different body",
          Status.UnprocessableContent
        ).response
      case Some(existing) => respond(existing)
      case None           =>
        for
          b        <- behaviour.get
          _        <- IO.sleep(b.latency)
          timedOut <- random.nextDouble.map(_ < b.timeoutRate)
          failed   <- random.nextDouble.map(_ < b.failureRate)
          recorded = processing.copy(status = if failed then PaymentStatus.FAILED else PaymentStatus.SUCCEEDED)
          _ <-
            if timedOut && !b.timeoutCharges then payments.update(_ - key)
            else payments.update(_.updated(key, recorded))
          response <- if timedOut then IO.sleep(b.hangFor) >> respond(recorded) else respond(recorded)
        yield response
    }

  private def respond(p: Payment): IO[Response[IO]] = p.status match
    case PaymentStatus.SUCCEEDED  => Created(p)
    case PaymentStatus.PROCESSING =>
      ProblemDetails("payment-in-progress", "A charge with this key is still processing", Status.Conflict).response
    case _ =>
      ProblemDetails("payment-declined", "Payment declined", Status.PaymentRequired).response

object PaymentsMock:

  val IdempotencyKey: CIString = ci"Idempotency-Key"

  def create(initial: Behaviour): IO[PaymentsMock] =
    (
      Ref.of[IO, Behaviour](initial),
      Ref.of[IO, Map[String, Payment]](Map.empty),
      Ref.of[IO, Map[String, Int]](Map.empty)
    )
      .flatMapN((b, p, r) => Random.scalaUtilRandom[IO].map(new PaymentsMock(b, p, r, _)))
