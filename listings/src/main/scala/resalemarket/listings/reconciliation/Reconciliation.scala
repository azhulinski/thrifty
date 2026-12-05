package resalemarket.listings.reconciliation

import cats.Monoid
import cats.effect.{IO, Resource}
import cats.syntax.all.*
import doobie.*
import doobie.implicits.*
import org.typelevel.log4cats.{Logger, LoggerFactory}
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

/** Safety net for a compensation that never happened (e.g. Listings was down when the saga released). It releases a
  * reservation only on positive evidence that its order failed, and never makes things worse: the release itself is
  * conditional on the listing still being reserved by that order.
  */
final class Reconciliation(
    xa: Transactor[IO],
    listings: ListingService,
    config: ReconciliationConfig,
    logger: Logger[IO]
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
    val what = s"listing ${s.listingId} reserved by order ${s.orderId} since ${s.reservedSince}"
    Verdict.of(s.order) match
      case Verdict.Release =>
        val correlation = s.order.flatMap(o => CorrelationId.parse(o.correlationId)).fold(CorrelationId.random)(IO.pure)
        correlation.flatMap { case given CorrelationId =>
          listings.execute(s.listingId, ListingCommand.Release(s.orderId)).flatMap {
            case Right(Executed(_, true)) =>
              logger.info(s"Released $what: order is ${s.order.map(_.status).mkString}").as(Report(released = 1))
            case other => // changed since the scan (e.g. released by the saga or another instance): nothing to do
              logger.info(s"Did not release $what: $other").as(Report())
          }
        }
      case Verdict.KeepInProgress(status) =>
        logger.warn(s"Kept $what: order is still $status").as(Report(inProgress = 1))
      case Verdict.Anomaly(reason) =>
        logger.warn(s"Anomaly, kept $what: $reason").as(Report(anomalies = 1))

object Reconciliation:

  def runInBackground(xa: Transactor[IO], listings: ListingService, config: ReconciliationConfig, ready: IO[Unit])(using
      lf: LoggerFactory[IO]
  ): Resource[IO, Unit] =
    val logger = lf.getLoggerFromName("reconciliation")
    val job    = Reconciliation(xa, listings, config, logger)
    val round  = job.runOnce
      .flatMap(r =>
        logger
          .info(s"Reconciliation: ${r.released} released, ${r.inProgress} in progress, ${r.anomalies} anomalies")
          .whenA(r.total > 0)
      )
      .handleErrorWith(e => logger.warn(s"Reconciliation failed: ${e.getMessage}"))
    (ready >> (IO.sleep(config.interval) >> round).foreverM).background.void
