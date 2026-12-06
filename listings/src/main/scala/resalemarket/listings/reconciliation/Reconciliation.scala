package resalemarket.listings.reconciliation

import cats.Monoid
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import io.prometheus.metrics.core.metrics.{Counter, Gauge}
import io.prometheus.metrics.model.registry.PrometheusRegistry
import org.typelevel.log4cats.{LoggerFactory, StructuredLogger}
import pureconfig.ConfigReader
import resalemarket.common.CorrelationId
import resalemarket.listings.{Executed, ListingService}
import resalemarket.listings.db.OrderViewSql
import resalemarket.listings.domain.*

import scala.concurrent.duration.FiniteDuration

/** `stuckAfter` should exceed a normal checkout; a shorter value only produces more "in progress" reports. */
final case class ReconciliationConfig(interval: FiniteDuration, stuckAfter: FiniteDuration, batchSize: Int)
    derives ConfigReader

final case class Report(released: Int = 0, inProgress: Int = 0, anomalies: Int = 0):
  def total: Int = released + inProgress + anomalies

object Report:
  given Monoid[Report] = Monoid.instance(
    Report(),
    (a, b) => Report(a.released + b.released, a.inProgress + b.inProgress, a.anomalies + b.anomalies)
  )

final class ReconciliationMetrics(registry: PrometheusRegistry):
  /** `anomaly` should stay at zero; a rising `in_progress` means orders are stuck in the saga. */
  val reservations: Counter = Counter
    .builder()
    .name("reconciliation_reservations")
    .help("Stuck reservations examined by reconciliation, by result: released, in_progress or anomaly")
    .labelNames("result")
    .register(registry)

  /** The latest run's findings: what is stuck now, rather than how often it was seen. */
  val current: Gauge = Gauge
    .builder()
    .name("reconciliation_stuck_reservations")
    .help("Stuck reservations found by the latest reconciliation run, by result")
    .labelNames("result")
    .register(registry)

object ReconciliationMetrics:
  def unregistered(): ReconciliationMetrics = ReconciliationMetrics(PrometheusRegistry())

/** Safety net for a compensation that never happened (e.g. Listings was down when the saga released). It releases a
  * reservation only on positive evidence that its order failed, and never makes things worse: the release itself is
  * conditional on the listing still being reserved by that order.
  */
final class Reconciliation(
    xa: Transactor[IO],
    listings: ListingService,
    config: ReconciliationConfig,
    logger: StructuredLogger[IO],
    metrics: ReconciliationMetrics = ReconciliationMetrics.unregistered()
):

  def runOnce: IO[Report] =
    def page(after: Option[StuckReservation], acc: Report): IO[Report] =
      OrderViewSql
        .stuck(config.stuckAfter, after.map(s => (s.reservedSince, s.listingId)), config.batchSize)
        .transact(xa)
        .flatMap { batch =>
          batch.foldMapM(handle).map(acc |+| _).flatMap { report =>
            if batch.sizeIs < config.batchSize then IO.pure(report) else page(batch.lastOption, report)
          }
        }
    page(None, Report())

  private def handle(s: StuckReservation): IO[Report] =
    handleOne(s).flatTap { r =>
      IO {
        if r.released > 0 then metrics.reservations.labelValues("released").inc()
        if r.inProgress > 0 then metrics.reservations.labelValues("in_progress").inc()
        if r.anomalies > 0 then metrics.reservations.labelValues("anomaly").inc()
      }
    }

  private def handleOne(s: StuckReservation): IO[Report] =
    val what = s"listing ${s.listingId} reserved by order ${s.orderId} since ${s.reservedSince}"
    val ctx  = Map("listingId" -> s.listingId.toString, "orderId" -> s.orderId.toString) ++
      s.order.map(o => "correlationId" -> o.correlationId)
    Verdict.of(s.order) match
      case Verdict.Release =>
        val correlation = s.order.flatMap(o => CorrelationId.parse(o.correlationId)).fold(CorrelationId.random)(IO.pure)
        correlation.flatMap { case given CorrelationId =>
          listings.execute(s.listingId, ListingCommand.Release(s.orderId)).flatMap {
            case Right(Executed(_, true)) =>
              logger.info(ctx)(s"Released $what: order is ${s.order.map(_.status).mkString}").as(Report(released = 1))
            case other => // changed since the scan (e.g. released by the saga or another instance): nothing to do
              logger.info(ctx)(s"Did not release $what: $other").as(Report())
          }
        }
      case Verdict.KeepInProgress(status) =>
        logger.warn(ctx)(s"Kept $what: order is still $status").as(Report(inProgress = 1))
      case Verdict.Anomaly(reason) =>
        logger.warn(ctx)(s"Anomaly, kept $what: $reason").as(Report(anomalies = 1))

object Reconciliation:

  def runInBackground(
      xa: Transactor[IO],
      listings: ListingService,
      config: ReconciliationConfig,
      ready: IO[Unit],
      metrics: ReconciliationMetrics
  )(using lf: LoggerFactory[IO]): Resource[IO, Unit] =
    val logger = lf.getLoggerFromName("reconciliation")
    val job    = Reconciliation(xa, listings, config, logger, metrics)
    val round  = job.runOnce
      .flatTap(r =>
        IO {
          metrics.current.labelValues("released").set(r.released.toDouble)
          metrics.current.labelValues("in_progress").set(r.inProgress.toDouble)
          metrics.current.labelValues("anomaly").set(r.anomalies.toDouble)
        }
      )
      .flatMap(r =>
        logger
          .info(s"Reconciliation: ${r.released} released, ${r.inProgress} in progress, ${r.anomalies} anomalies")
          .whenA(r.total > 0)
      )
      .handleErrorWith(e => logger.warn(s"Reconciliation failed: ${e.getMessage}"))
    (ready >> (IO.sleep(config.interval) >> round).foreverM).background.void
