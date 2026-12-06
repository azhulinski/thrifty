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
  run / fork  := true,
  Test / fork := true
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
  .dependsOn(commonDep)
  .settings(commonSettings)

lazy val orders = project
  .dependsOn(commonDep, listings % "test->compile", paymentsMock % "test->compile") // real services in tests
  .settings(commonSettings)

lazy val paymentsMock = Project("payments-mock", file("payments-mock"))
  .dependsOn(commonDep)
  .settings(commonSettings)

lazy val feed = project
  .dependsOn(commonDep)
  .settings(commonSettings)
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
