package resalemarket.common

import cats.effect.IO
import org.http4s.Request
import org.typelevel.ci.*

opaque type CorrelationId = String

object CorrelationId:

  val Header: CIString = ci"X-Correlation-Id"

  private val Valid = "[A-Za-z0-9._:-]{1,128}".r

  def parse(value: String): Option[CorrelationId] = Option.when(Valid.matches(value))(value)

  def random: IO[CorrelationId] = IO.randomUUID.map(_.toString)

  /** Untrusted header values are replaced rather than propagated into events and logs. */
  def fromRequest(req: Request[IO]): IO[CorrelationId] =
    req.headers.get(Header).flatMap(h => parse(h.head.value)).fold(random)(IO.pure)

  def within[A](req: Request[IO])(f: CorrelationId ?=> IO[A]): IO[A] =
    fromRequest(req).flatMap(id => f(using id))

  extension (id: CorrelationId) def value: String = id
