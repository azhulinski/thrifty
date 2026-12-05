package resalemarket.payments

import cats.effect.IO
import io.circe.Json
import io.circe.syntax.*
import munit.CatsEffectSuite
import org.http4s.*
import org.http4s.circe.CirceEntityCodec.*
import org.http4s.implicits.*

import scala.concurrent.duration.*

class PaymentsMockSuite extends CatsEffectSuite:

  private def charge(mock: PaymentsMock, key: String, amount: BigDecimal = BigDecimal(10)): IO[Response[IO]] =
    mock.routes.orNotFound.run(
      Request[IO](Method.POST, uri"/payments")
        .withEntity(ChargeRequest(amount, "EUR").asJson)
        .putHeaders(Header.Raw(PaymentsMock.IdempotencyKey, key))
    )

  private def lookup(mock: PaymentsMock, key: String): IO[(Status, Json)] =
    mock.routes.orNotFound.run(Request[IO](Method.GET, Uri.unsafeFromString(s"/payments/$key"))).flatMap { r =>
      r.as[Json].map(r.status -> _)
    }

  private def status(json: Json) = json.hcursor.get[String]("status").toOption

  test("a charge succeeds once and is replayed for the same key"):
    for
      mock <- PaymentsMock.create(Behaviour.reliable)
      a    <- charge(mock, "k1")
      b    <- charge(mock, "k1")
      l    <- lookup(mock, "k1")
      n    <- mock.requestCount("k1")
    yield
      assertEquals((a.status, b.status), (Status.Created, Status.Created))
      assertEquals((l._1, status(l._2)), (Status.Ok, Some("SUCCEEDED")))
      assertEquals(n, 2)

  test("a declined charge is 402 and looks up as FAILED"):
    for
      mock <- PaymentsMock.create(Behaviour.reliable.copy(failureRate = 1.0))
      r    <- charge(mock, "k2")
      l    <- lookup(mock, "k2")
    yield
      assertEquals(r.status, Status.PaymentRequired)
      assertEquals(status(l._2), Some("FAILED"))

  test("an unknown key looks up as NOT_FOUND"):
    PaymentsMock.create(Behaviour.reliable).flatMap(lookup(_, "nope")).map { (s, json) =>
      assertEquals((s, status(json)), (Status.NotFound, Some("NOT_FOUND")))
    }

  test("the same key with a different amount is 422"):
    for
      mock <- PaymentsMock.create(Behaviour.reliable)
      _    <- charge(mock, "k3")
      r    <- charge(mock, "k3", BigDecimal(11))
    yield assertEquals(r.status, Status.UnprocessableContent)

  test("a timeout hangs the response; the charge is recorded only when timeoutCharges is set"):
    val hanging = Behaviour.reliable.copy(timeoutRate = 1.0, hangFor = 10.seconds)
    for
      charged    <- PaymentsMock.create(hanging)
      dropped    <- PaymentsMock.create(hanging.copy(timeoutCharges = false))
      _          <- charge(charged, "k4").timeout(300.millis).attempt
      _          <- charge(dropped, "k5").timeout(300.millis).attempt
      afterCharg <- lookup(charged, "k4")
      afterDrop  <- lookup(dropped, "k5")
    yield
      assertEquals(status(afterCharg._2), Some("SUCCEEDED"))
      assertEquals(status(afterDrop._2), Some("NOT_FOUND"))

  test("while unavailable every payments call is 503"):
    for
      mock <- PaymentsMock.create(Behaviour.reliable.copy(unavailable = true))
      r    <- charge(mock, "k6")
      l    <- lookup(mock, "k6")
    yield assertEquals((r.status, l._1), (Status.ServiceUnavailable, Status.ServiceUnavailable))

  test("a missing Idempotency-Key is 400"):
    PaymentsMock
      .create(Behaviour.reliable)
      .flatMap { mock =>
        mock.routes.orNotFound.run(Request[IO](Method.POST, uri"/payments").withEntity(ChargeRequest(1, "EUR").asJson))
      }
      .map(r => assertEquals(r.status, Status.BadRequest))

  test("a charge in flight looks up as PROCESSING, and a concurrent retry is 409"):
    for
      mock   <- PaymentsMock.create(Behaviour.reliable.copy(latency = 2.seconds))
      first  <- charge(mock, "k7").start
      _      <- IO.sleep(200.millis)
      during <- lookup(mock, "k7")
      retry  <- charge(mock, "k7")
      done   <- first.joinWithNever
      after  <- lookup(mock, "k7")
    yield
      assertEquals((during._1, status(during._2)), (Status.Ok, Some("PROCESSING")))
      assertEquals(retry.status, Status.Conflict)
      assertEquals(done.status, Status.Created)
      assertEquals(status(after._2), Some("SUCCEEDED"))
