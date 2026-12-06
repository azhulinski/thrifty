package resalemarket.common.db

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import com.zaxxer.hikari.HikariConfig
import doobie.hikari.HikariTransactor
import doobie.implicits.*
import org.flywaydb.core.Flyway
import org.typelevel.log4cats.LoggerFactory
import pureconfig.ConfigReader
import resalemarket.common.{Backoff, Retry}
import resalemarket.common.http.ReadinessCheck
import resalemarket.common.metrics.Metrics

import scala.concurrent.duration.*

/** `backgroundPoolSize`: when > 0, a service gives its background work (saga, relay) a separate pool of this size, so
  * API traffic cannot starve it (ADR 0009).
  */
final case class DbConfig(
    url: String,
    user: String,
    password: String,
    schema: String,
    poolSize: Int,
    connectionTimeout: FiniteDuration,
    backgroundPoolSize: Int = 0
) derives ConfigReader

object Database:

  def transactor(
      config: DbConfig,
      poolName: String = "",
      poolSize: Option[Int] = None
  ): Resource[IO, HikariTransactor[IO]] =
    val hikari = HikariConfig()
    if poolName.nonEmpty then hikari.setPoolName(poolName)
    hikari.setDriverClassName("org.postgresql.Driver")
    hikari.setJdbcUrl(config.url)
    hikari.setUsername(config.user)
    hikari.setPassword(config.password)
    hikari.setSchema(config.schema)
    hikari.setMaximumPoolSize(poolSize.getOrElse(config.poolSize))
    hikari.setConnectionTimeout(config.connectionTimeout.toMillis)
    hikari.setInitializationFailTimeout(-1) // start without a DB; /ready reports it
    HikariTransactor.fromHikariConfig[IO](hikari)

  /** Samples the pool every second: saturation (active = max, pending > 0) shows up here before anywhere else. */
  def poolMetrics(xa: HikariTransactor[IO], pool: String, metrics: Metrics): Resource[IO, Unit] =
    val sample = IO {
      Option(xa.kernel.getHikariPoolMXBean).foreach { p =>
        metrics.dbPool.labelValues(pool, "active").set(p.getActiveConnections.toDouble)
        metrics.dbPool.labelValues(pool, "idle").set(p.getIdleConnections.toDouble)
        metrics.dbPool.labelValues(pool, "pending").set(p.getThreadsAwaitingConnection.toDouble)
        metrics.dbPool.labelValues(pool, "max").set(xa.kernel.getMaximumPoolSize.toDouble)
      }
    }
    (sample.attempt >> IO.sleep(1.second)).foreverM.background.void

  def readinessCheck(xa: HikariTransactor[IO]): ReadinessCheck =
    ReadinessCheck("postgres", sql"select 1".query[Int].unique.transact(xa).void)

  def migrate(xa: HikariTransactor[IO], schema: String): IO[Unit] =
    IO.blocking {
      Flyway
        .configure()
        .dataSource(xa.kernel)
        .schemas(schema)
        .locations(s"classpath:db/migration/$schema") // per service: several services share a test classpath
        .createSchemas(false)
        .load()
        .migrate()
    }.void

  /** Retries Flyway until it succeeds; the readiness check is DOWN and `applied` blocks until then. */
  def migrateInBackground(xa: HikariTransactor[IO], schema: String)(using
      lf: LoggerFactory[IO]
  ): Resource[IO, Migrations] =
    val logger = lf.getLoggerFromName("migrations")
    for
      done <- Deferred[IO, Unit].toResource
      run = Retry.forever(migrate(xa, schema), Backoff(500.millis, 10.seconds)) { (e, attempt) =>
        logger.warn(s"Migration attempt $attempt failed: ${e.getMessage}")
      } >> logger.info(s"Migrations applied to schema '$schema'") >> done.complete(()).void
      _ <- run.background
    yield Migrations(
      ReadinessCheck(
        "migrations",
        done.tryGet.flatMap(r => IO.raiseWhen(r.isEmpty)(IllegalStateException("migrations not applied yet")))
      ),
      done.get
    )

final case class Migrations(readiness: ReadinessCheck, applied: IO[Unit])
