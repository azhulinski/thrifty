package resalemarket.orders.saga

import cats.effect.std.Random
import cats.effect.{IO, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import org.typelevel.log4cats.{LoggerFactory, StructuredLogger}
import pureconfig.ConfigReader
import resalemarket.common.outbox.Outbox
import resalemarket.common.{Backoff, Retry}
import resalemarket.orders.clients.{ListingsClient, PaymentsClient}
import resalemarket.orders.db.OrderSql
import resalemarket.orders.domain.*

import scala.concurrent.duration.*

/** `lease` must outlast one step including its HTTP retries; after a crash, orders resume when it expires. Failed steps
  * wait `retryInitial`, doubling up to `retryMax`. On shutdown, steps in flight get `drainTimeout` to finish.
  */
final case class SagaConfig(
    pollInterval: FiniteDuration,
    batchSize: Int,
    concurrency: Int,
    lease: FiniteDuration,
    retryInitial: FiniteDuration,
    retryMax: FiniteDuration,
    drainTimeout: FiniteDuration
) derives ConfigReader

final class SagaWorker(
    xa: Transactor[IO],
    listings: ListingsClient,
    payments: PaymentsClient,
    config: SagaConfig,
    outboxTable: String,
    random: Random[IO],
    logger: StructuredLogger[IO],
    metrics: SagaMetrics,
    draining: Ref[IO, Boolean]
):
  private val backoff = Backoff(config.retryInitial, config.retryMax)

  /** Claims due orders and drives each as far as it can go now; returns how many were claimed. */
  def runOnce: IO[Int] =
    draining.get.ifM(
      IO.pure(0),
      OrderSql.claim(config.batchSize, config.lease).transact(xa).flatMap { orders =>
        orders.parTraverseN(config.concurrency)(drive).as(orders.size)
      }
    )

  /** Stops claiming; steps in flight are saved with their lease released, so another instance continues at once. */
  def drain: IO[Unit] = draining.set(true)

  def isDraining: IO[Boolean] = draining.get

  private def drive(order: Order): IO[Unit] =
    val ctx = Map("correlationId" -> order.correlationId, "orderId" -> order.id.toString)
    for
      outcome <- execute(order)
      next = Saga.decide(order, outcome)
      handOver <- draining.get
      saved    <- persist(order, next, handOver)
      _        <- saved match
        case None    => logger.warn(ctx)(s"Order ${order.id}: lease lost, skipping")
        case Some(o) =>
          next.retry match
            case Some(why) =>
              IO(metrics.stepFailures.labelValues(order.step.toString).inc()) >>
                logger.warn(ctx)(s"Order ${o.id} step ${o.step} failed (attempt ${o.attempts}): $why")
            case None =>
              logger.info(ctx)(s"Order ${o.id}: ${order.step} -> ${o.step}, status ${o.status}") >>
                drive(o).whenA(o.step != SagaStep.DONE && !handOver)
    yield ()

  def sampleOpenOrders: IO[Unit] =
    OrderSql.openByStatus.transact(xa).flatMap { counts =>
      IO(
        OrderStatus.values
          .foreach(s => metrics.openOrders.labelValues(s.toString).set(counts.getOrElse(s, 0L).toDouble))
      )
    }

  /** Every call is idempotent per order id, so re-running a step after a crash is safe. */
  private def execute(order: Order): IO[StepOutcome] =
    val cid = order.correlationId
    val run = (order.step, order.amount, order.currency) match
      case (SagaStep.RESERVE, _, _)            => listings.reserve(order.listingId, order.id, cid)
      case (SagaStep.CHARGE, Some(a), Some(c)) => payments.charge(order.id.toString, a, c, cid)
      case (SagaStep.CHECK_PAYMENT, _, _)      => payments.lookup(order.id.toString, cid)
      case (SagaStep.MARK_SOLD, _, _)          => listings.markSold(order.listingId, order.id, cid)
      case (SagaStep.RELEASE, _, _)            => listings.release(order.listingId, order.id, cid)
      case (step, _, _) => IO.raiseError(IllegalStateException(s"Order ${order.id} cannot run step $step"))
    run.handleError(e => StepOutcome.Failed(Option(e.getMessage).getOrElse(e.getClass.getSimpleName)))

  private def persist(order: Order, next: Next, handOver: Boolean): IO[Option[Order]] =
    val retrying = next.retry.isDefined
    val attempts = if retrying && next.step == order.step then order.attempts + 1 else 0
    val lease    = Option.when(next.step != SagaStep.DONE && !retrying && !handOver)(config.lease)
    for
      delay   <- if retrying then Retry.jittered(backoff, order.attempts, random) else IO.pure(Duration.Zero)
      eventId <- IO.randomUUID
      saved   <- OrderSql
        .save(order, next, attempts, delay, lease)
        .flatTap {
          case Some(o) if o.status != order.status => Outbox.insert(outboxTable, OrderEvent.envelope(o, eventId))
          case _                                   => ().pure[ConnectionIO]
        }
        .transact(xa)
      _ <- saved
        .filter(_.status != order.status)
        .traverse_(o => IO(metrics.statusChanges.labelValues(o.status.toString).inc()))
    yield saved

object SagaWorker:

  def apply(
      xa: Transactor[IO],
      listings: ListingsClient,
      payments: PaymentsClient,
      config: SagaConfig,
      outboxTable: String,
      metrics: SagaMetrics = SagaMetrics.unregistered()
  )(using
      lf: LoggerFactory[IO]
  ): IO[SagaWorker] =
    (Random.scalaUtilRandom[IO], Ref.of[IO, Boolean](false)).mapN { (random, draining) =>
      new SagaWorker(
        xa,
        listings,
        payments,
        config,
        outboxTable,
        random,
        lf.getLoggerFromName("saga"),
        metrics,
        draining
      )
    }

  /** Polls once `ready` completes (e.g. migrations applied). On release it drains: the current round gets
    * `drainTimeout` to finish and is then cancelled, leaving its orders to resume elsewhere when their leases expire.
    */
  def runInBackground(worker: SagaWorker, config: SagaConfig, ready: IO[Unit])(using
      lf: LoggerFactory[IO]
  ): Resource[IO, Unit] =
    val logger = lf.getLoggerFromName("saga")
    val round  = worker.runOnce
      .handleErrorWith(e => logger.warn(s"Saga round failed: ${e.getMessage}").as(0))
      .flatMap(n => IO.sleep(config.pollInterval).whenA(n == 0))
    def loop: IO[Unit] = worker.isDraining.ifM(IO.unit, round >> loop)
    val sampling = (worker.sampleOpenOrders.handleErrorWith(e => logger.debug(s"Sampling failed: ${e.getMessage}")) >>
      IO.sleep(5.seconds)).foreverM
    for
      _ <- sampling.background
      _ <- Resource.make((ready >> loop).start) { fiber =>
        logger.info("Saga draining") >> worker.drain >>
          fiber.join.void.timeoutTo(config.drainTimeout, logger.warn("Saga did not drain in time") >> fiber.cancel)
      }
    yield ()
