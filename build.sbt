import Dependencies.*

ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "resalemarket"
ThisBuild / version      := "0.1.0-SNAPSHOT"

lazy val isCI = sys.env.get("CI").exists(_.nonEmpty)

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Wunused:all",
    "-Wvalue-discard"
  ) ++ (if (isCI) Seq("-Werror") else Nil),
  libraryDependencies ++= testDeps,
  Compile / packageDoc / publishArtifact := false,
  run / fork                             := true,
  Test / fork                            := true
)

// Images: ghcr.io/<owner>/resale-market-<service>:<IMAGE_TAG> (ADR 0010)
lazy val imageRegistry = sys.env.getOrElse("IMAGE_REGISTRY", "ghcr.io/azhulinski")
lazy val imageTag      = sys.env.getOrElse("IMAGE_TAG", "dev")

def service(port: Int) = Seq(
  Docker / packageName := s"resale-market-${name.value}",
  Docker / version     := imageTag,
  dockerRepository     := Some(imageRegistry),
  dockerBaseImage      := "eclipse-temurin:17-jre",
  dockerExposedPorts   := Seq(port),
  dockerUpdateLatest   := false,
  makeBatScripts       := Seq.empty,
  dockerLabels         := Map("org.opencontainers.image.source" -> "https://github.com/azhulinski/thrifty"),
  // heap follows the container's memory limit; an OOM ends the process so Kubernetes restarts it
  Universal / javaOptions ++= Seq("-J-XX:MaxRAMPercentage=75", "-J-XX:+ExitOnOutOfMemoryError")
)

lazy val root = (project in file("."))
  .aggregate(common, listings, orders, paymentsMock, feed, gatling)
  .settings(
    name           := "resale-market",
    publish / skip := true
  )

lazy val common = project
  .settings(commonSettings)
  .settings(
    libraryDependencies ++= Seq(
      catsEffect,
      pureconfig,
      kafka
    ) ++ http4s ++ circe ++ doobie ++ flyway ++ logging ++ metrics,
    Test / unmanagedResourceDirectories += (ThisBuild / baseDirectory).value / "docker" / "postgres" / "init"
  )

lazy val commonDep = common % "compile->compile;test->test"

lazy val listings = project
  .enablePlugins(JavaAppPackaging, DockerPlugin)
  .dependsOn(commonDep)
  .settings(commonSettings, service(8081))

lazy val orders = project
  .enablePlugins(JavaAppPackaging, DockerPlugin)
  .dependsOn(commonDep, listings % "test->compile", paymentsMock % "test->compile") // real services in tests
  .settings(commonSettings, service(8082))

lazy val paymentsMock = Project("payments-mock", file("payments-mock"))
  .enablePlugins(JavaAppPackaging, DockerPlugin)
  .dependsOn(commonDep)
  .settings(commonSettings, service(8083))

lazy val feed = project
  .enablePlugins(JavaAppPackaging, DockerPlugin)
  .dependsOn(commonDep)
  .settings(commonSettings, service(8084))
  .settings(libraryDependencies += dynamodb)

// Load tests against a running system; Gatling's Scala DSL is built for Scala 2.13 (ADR 0009)
lazy val gatling = project
  .enablePlugins(GatlingPlugin)
  .settings(
    scalaVersion := "2.13.18",
    libraryDependencies ++= Dependencies.gatling,
    publish / skip := true,
    Test / test    := {}, // simulations run only with gatling/Gatling/test
    Gatling / javaOptions ++= sys.props.collect { case (k, v) if k.startsWith("load.") => s"-D$k=$v" }.toSeq
  )
