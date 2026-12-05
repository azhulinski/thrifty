package resalemarket.common

import cats.effect.IO
import cats.effect.std.Random

import scala.concurrent.duration.*

final case class Backoff(initial: FiniteDuration, max: FiniteDuration, factor: Double = 2.0):
  def delay(attempt: Int): FiniteDuration =
    val raw = initial.toMillis * math.pow(factor, attempt.toDouble)
    math.min(raw, max.toMillis.toDouble).toLong.millis

object Retry:

  /** Exponential backoff with full jitter: sleep a random time in [0, delay(attempt)]. */
  def jittered(backoff: Backoff, attempt: Int, random: Random[IO]): IO[FiniteDuration] =
    random.betweenLong(0L, backoff.delay(attempt).toMillis + 1).map(_.millis)

  /** Retries every failure up to `maxAttempts` in total; only for calls that are safe to repeat. */
  def limited[A](io: IO[A], maxAttempts: Int, backoff: Backoff, random: Random[IO]): IO[A] =
    def loop(attempt: Int): IO[A] =
      io.handleErrorWith { e =>
        if attempt + 1 >= maxAttempts then IO.raiseError(e)
        else jittered(backoff, attempt, random).flatMap(IO.sleep) >> loop(attempt + 1)
      }
    loop(0)

  def forever[A](io: IO[A], backoff: Backoff)(onError: (Throwable, Int) => IO[Unit]): IO[A] =
    Random.scalaUtilRandom[IO].flatMap { random =>
      def loop(attempt: Int): IO[A] =
        io.handleErrorWith { e =>
          onError(e, attempt + 1) >> jittered(backoff, attempt, random).flatMap(IO.sleep) >> loop(attempt + 1)
        }
      loop(0)
    }
