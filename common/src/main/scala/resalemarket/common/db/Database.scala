package resalemarket.common.db

import cats.effect.{Deferred, IO, Resource}
import com.zaxxer.hikari.HikariConfig
import doobie.hikari.HikariTransactor
import doobie.implicits.*
import org.flywaydb.core.Flyway
import org.typelevel.log4cats.LoggerFactory
import pureconfig.ConfigReader
import resalemarket.common.{Backoff, Retry}
import resalemarket.common.http.ReadinessCheck

import scala.concurrent.duration.*

final case class DbConfig(
    url: String,
    user: String,
    password: String,
    schema: String,
    poolSize: Int,
    connectionTimeout: FiniteDuration
) derives ConfigReader

object Database:

  def transactor(config: DbConfig): Resource[IO, HikariTransactor[IO]] =
    val hikari = HikariConfig()
    hikari.setDriverClassName("org.postgresql.Driver")
    hikari.setJdbcUrl(config.url)
    hikari.setUsername(config.user)
    hikari.setPassword(config.password)
    hikari.setSchema(config.schema)
    hikari.setMaximumPoolSize(config.poolSize)
    hikari.setConnectionTimeout(config.connectionTimeout.toMillis)
    hikari.setInitializationFailTimeout(-1) // start without a DB; /ready reports it
    HikariTransactor.fromHikariConfig[IO](hikari)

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
