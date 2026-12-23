import Dependencies.*

lazy val scmUrl = "https://github.com/sky-uk/fs2-kafka-topic-loader"

organization := "uk.sky"
description  := "Read the contents of provided Kafka topics"
licenses     := List(License("BSD-3-Clause", uri("https://opensource.org/licenses/BSD-3-Clause")))
homepage     := Some(uri(scmUrl))
developers   := List(
  Developer(
    "Sky UK OSS",
    "Sky UK OSS",
    sys.env.getOrElse("SONATYPE_EMAIL", scmUrl),
    uri(scmUrl)
  )
)

scalaVersion      := "3.9.0"
semanticdbEnabled := true
semanticdbVersion := scalafixSemanticdb.revision
CommonSettings.default

sys.env.get("SBT_MAVEN_MIRROR_URL") match {
  case Some(mirror) =>
    Seq(
      ThisBuild / resolvers += "build mirror" at mirror,
      ThisBuild / scalafixResolvers := Nil
    )
  case _            => Seq.empty
}

lazy val root = rootProject.autoAggregate
  .settings(
    name                     := "fs2-kafka-topic-loader",
    Test / parallelExecution := false,
    Test / fork              := true,
    libraryDependencies ++= Seq(
      Cats.core,
      Cats.effect,
      Cats.log4cats,
      Cats.log4catsSlf4j  % Test,
      Fs2.core,
      Fs2.kafka,
      catsEffectTesting   % Test,
      logbackClassic      % Test,
      scalaTest           % Test,
      testContainersKafka % Test
    )
  )

lazy val it = (project in file("it"))
  .settings(
    name           := "integration-test",
    publish / skip := true
  )
  .dependsOn(root % "test->test;compile->compile")

Global / scalafmtOnCompile := true
