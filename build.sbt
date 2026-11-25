ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "me.bataillec.portfolio"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-Wunused:imports", "-Werror")

val scalatest = "org.scalatest" %% "scalatest" % "3.2.20" % Test

lazy val commonSettings = Seq(
  libraryDependencies += scalatest,
  Test / fork := true
)

lazy val domain = project
  .in(file("domain"))
  .settings(commonSettings, name := "normalizer-domain")

lazy val app = project
  .in(file("app"))
  .dependsOn(domain)
  .enablePlugins(JavaAppPackaging)
  .settings(
    commonSettings,
    name := "data-stream-normalizer",
    Compile / mainClass := Some("me.bataillec.portfolio.normalizer.Main")
  )

lazy val benchmarks = project
  .in(file("benchmarks"))
  .dependsOn(domain)
  .settings(commonSettings, name := "normalizer-benchmarks", publish / skip := true)

lazy val root = project
  .in(file("."))
  .aggregate(domain, app, benchmarks)
  .settings(
    name                           := "data-stream-normalizer-root",
    publish / skip                 := true,
    coverageMinimumStmtTotal       := 85,
    coverageFailOnMinimum          := true
  )
