import sbt.*

object Dependencies {

  object V {
    val catsEffect      = "3.7.1"
    val http4s          = "0.23.39"
    val circe           = "0.14.17"
    val doobie          = "1.0.0-RC12"
    val flyway          = "13.13.0"
    val postgres        = "42.7.15"
    val fs2Kafka        = "3.9.1"
    val pureconfig      = "0.17.11"
    val log4cats        = "2.8.0"
    val logback         = "1.6.8"
    val awsSdk          = "2.59.14"
    val munit           = "1.3.6"
    val munitCE         = "2.2.1"
    val testcontainersS = "0.44.1"
    val testcontainers  = "2.0.5"
    val prometheus      = "1.10.0"
    val gatling         = "3.16.1"
  }

  val catsEffect = "org.typelevel" %% "cats-effect" % V.catsEffect

  val http4s = Seq(
    "org.http4s" %% "http4s-ember-server" % V.http4s,
    "org.http4s" %% "http4s-ember-client" % V.http4s,
    "org.http4s" %% "http4s-dsl"          % V.http4s,
    "org.http4s" %% "http4s-circe"        % V.http4s
  )

  val circe = Seq(
    "io.circe" %% "circe-core"    % V.circe,
    "io.circe" %% "circe-generic" % V.circe,
    "io.circe" %% "circe-parser"  % V.circe
  )

  val doobie = Seq(
    "org.tpolecat"  %% "doobie-core"     % V.doobie,
    "org.tpolecat"  %% "doobie-hikari"   % V.doobie,
    "org.tpolecat"  %% "doobie-postgres" % V.doobie,
    "org.postgresql" % "postgresql"      % V.postgres
  )

  val flyway = Seq(
    "org.flywaydb" % "flyway-core"                % V.flyway,
    "org.flywaydb" % "flyway-database-postgresql" % V.flyway
  )

  val pureconfig = "com.github.pureconfig" %% "pureconfig-core" % V.pureconfig

  val logging = Seq(
    "org.typelevel" %% "log4cats-slf4j"  % V.log4cats,
    "ch.qos.logback" % "logback-classic" % V.logback
  )

  val metrics = Seq(
    "io.prometheus" % "prometheus-metrics-core"                   % V.prometheus,
    "io.prometheus" % "prometheus-metrics-exposition-textformats" % V.prometheus,
    "io.prometheus" % "prometheus-metrics-instrumentation-jvm"    % V.prometheus
  )

  val kafka = "com.github.fd4s" %% "fs2-kafka" % V.fs2Kafka

  val dynamodb = "software.amazon.awssdk" % "dynamodb" % V.awsSdk

  val gatling = Seq(
    "io.gatling.highcharts" % "gatling-charts-highcharts" % V.gatling % Test,
    "io.gatling"            % "gatling-test-framework"    % V.gatling % Test
  )

  val testDeps = Seq(
    "org.scalameta"     %% "munit"                           % V.munit           % Test,
    "org.typelevel"     %% "munit-cats-effect"               % V.munitCE         % Test,
    "com.dimafeng"      %% "testcontainers-scala-postgresql" % V.testcontainersS % Test,
    "org.testcontainers" % "testcontainers-kafka"            % V.testcontainers  % Test
  )
}
