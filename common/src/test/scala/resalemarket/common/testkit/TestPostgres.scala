package resalemarket.common.testkit

import cats.effect.{IO, Resource}
import com.dimafeng.testcontainers.PostgreSQLContainer
import doobie.hikari.HikariTransactor
import org.testcontainers.utility.{DockerImageName, MountableFile}
import resalemarket.common.db.{Database, DbConfig}

import scala.concurrent.duration.*

object TestPostgres:

  private val InitScript = "01-schemas-and-users.sql"

  val container: Resource[IO, PostgreSQLContainer] =
    Resource.make(IO.blocking {
      val pg = PostgreSQLContainer(
        dockerImageNameOverride = DockerImageName.parse("postgres:18.7-alpine"),
        databaseName = "resale",
        username = "postgres",
        password = "postgres"
      )
      pg.container.withCopyFileToContainer(
        MountableFile.forClasspathResource(InitScript),
        s"/docker-entrypoint-initdb.d/$InitScript"
      )
      pg.start()
      pg
    })(pg => IO.blocking(pg.stop()))

  def config(pg: PostgreSQLContainer, user: String, password: String, schema: String): DbConfig =
    DbConfig(pg.jdbcUrl, user, password, schema, poolSize = 10, connectionTimeout = 5.seconds)

  /** A migrated database for one service schema (user `<schema>_svc`, password `<schema>_pw`). */
  def migrated(schema: String): Resource[IO, HikariTransactor[IO]] =
    container.flatMap(migratedOn(_, schema))

  def migratedOn(pg: PostgreSQLContainer, schema: String): Resource[IO, HikariTransactor[IO]] =
    for
      xa <- Database.transactor(config(pg, s"${schema}_svc", s"${schema}_pw", schema))
      _  <- Database.migrate(xa, schema).toResource
    yield xa
