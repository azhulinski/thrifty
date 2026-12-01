package resalemarket.common.db

import cats.effect.{IO, Resource}
import com.zaxxer.hikari.HikariConfig
import doobie.hikari.HikariTransactor
import doobie.implicits.*
import pureconfig.ConfigReader
import resalemarket.common.http.ReadinessCheck

import scala.concurrent.duration.FiniteDuration

final case class DbConfig(
    url: String,
    user: String,
    password: String,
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
    hikari.setMaximumPoolSize(config.poolSize)
    hikari.setConnectionTimeout(config.connectionTimeout.toMillis)
    hikari.setInitializationFailTimeout(-1) // start without a DB; /ready reports it
    HikariTransactor.fromHikariConfig[IO](hikari)

  def readinessCheck(xa: HikariTransactor[IO]): ReadinessCheck =
    ReadinessCheck("postgres", sql"select 1".query[Int].unique.transact(xa).void)
