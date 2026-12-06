ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "me.bataillec.portfolio"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-Wunused:imports", "-Werror")

val zioVersion       = "2.1.27"
val zioConfigVersion = "4.1.2"

val scalatest = "org.scalatest" %% "scalatest" % "3.2.20" % Test

lazy val commonSettings = Seq(
  libraryDependencies += scalatest,
  Test / fork := true
)

lazy val domain = project
  .in(file("domain"))
  .settings(
    commonSettings,
    name := "normalizer-domain",
    // FastParse 3.1.1's macros expand to the deprecated Predef.ArrowAssoc; nothing we can fix on our side
    scalacOptions += "-Wconf:msg=ArrowAssoc:s",
    libraryDependencies += "com.lihaoyi" %% "fastparse" % "3.1.1"
  )

// zio-http 3.12 needs zio-schema 1.x, zio-jdbc 0.1.2 was built against 0.4.x and only uses it for statement encoding.
// The integration tests exercise every SeenStore query against Postgres, which is how this pairing is checked.
ThisBuild / libraryDependencySchemes += "dev.zio" %% "zio-schema" % VersionScheme.Always

lazy val app = project
  .in(file("app"))
  .dependsOn(domain)
  .enablePlugins(JavaAppPackaging)
  .settings(
    commonSettings,
    name := "data-stream-normalizer",
    libraryDependencies ++= Seq(
      "dev.zio"       %% "zio"                 % zioVersion,
      "dev.zio"       %% "zio-streams"         % zioVersion,
      "dev.zio"       %% "zio-kafka"           % "4.2.0",
      "dev.zio"       %% "zio-http"            % "3.12.0",
      "dev.zio"       %% "zio-config"          % zioConfigVersion,
      "dev.zio"       %% "zio-config-typesafe" % zioConfigVersion,
      "dev.zio"       %% "zio-config-magnolia" % zioConfigVersion,
      "dev.zio"       %% "zio-jdbc"            % "0.1.2",
      "org.postgresql"     % "postgresql"                % "42.7.15",
      "org.flywaydb"       % "flyway-core"               % "13.13.0",
      "org.flywaydb"       % "flyway-database-postgresql" % "13.13.0",
      "org.slf4j"      % "slf4j-simple"        % "2.0.17",
      "org.testcontainers" % "testcontainers-kafka"      % "2.0.5"  % Test,
      "org.testcontainers" % "testcontainers-postgresql" % "2.0.5"  % Test,
      "com.networknt"      % "json-schema-validator"     % "3.0.9"  % Test
    ),
    // The coverage gate runs on unit tests only. The Kafka wiring is exercised by the integration test
    // (`mise run it`, needs Docker), so it is left out of the statement count rather than counted as 0%.
    coverageExcludedFiles := ".*/app/src/main/.*",
    // Integration tests carry the IntegrationTest tag and run only with -Dit=true
    Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, if sys.props.contains("it") then "-n" else "-l", "me.bataillec.portfolio.IntegrationTest"),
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
