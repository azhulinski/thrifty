package resalemarket.common.db

import cats.effect.IO
import doobie.Transactor
import doobie.implicits.*
import munit.CatsEffectSuite
import resalemarket.common.testkit.TestPostgres

import scala.concurrent.duration.*

class PostgresIsolationSuite extends CatsEffectSuite:

  override val munitIOTimeout: Duration = 2.minutes

  private val postgres       = ResourceSuiteLocalFixture("postgres", TestPostgres.container)
  override def munitFixtures = List(postgres)

  private def xa(user: String, password: String): Transactor[IO] =
    Transactor.fromDriverManager[IO]("org.postgresql.Driver", postgres().jdbcUrl, user, password, None)

  private val InsufficientPrivilege = "42501"

  private def denied(io: IO[?]): IO[Unit] =
    io.attempt.map {
      case Left(e: java.sql.SQLException) => assertEquals(e.getSQLState, InsufficientPrivilege, e.getMessage)
      case other                          => fail(s"expected permission denied, got $other")
    }

  test("each service user owns its schema and cannot access the other one"):
    val listings = xa("listings_svc", "listings_pw")
    val orders   = xa("orders_svc", "orders_pw")
    for
      _ <- sql"create table t_listings (id int)".update.run.transact(listings)
      _ <- sql"create table t_orders (id int)".update.run.transact(orders)
      _ <- sql"insert into listings.t_listings values (1)".update.run.transact(listings)
      _ <- sql"insert into orders.t_orders values (1)".update.run.transact(orders)

      _ <- denied(sql"select id from orders.t_orders".query[Int].to[List].transact(listings))
      _ <- denied(sql"select id from listings.t_listings".query[Int].to[List].transact(orders))
      _ <- denied(sql"create table orders.sneaky (id int)".update.run.transact(listings))
      _ <- denied(sql"create table listings.sneaky (id int)".update.run.transact(orders))
      _ <- denied(sql"create table public.shared (id int)".update.run.transact(listings))
    yield ()
