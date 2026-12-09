name := "CampaignIQ"

version := "0.1.0"

scalaVersion := "2.13.16"

libraryDependencies +=
  "org.apache.spark" %% "spark-sql" % "4.0.1"

libraryDependencies += "org.apache.kafka" % "kafka-clients" % "4.0.1"
// Connector 11.x supports Spark 4 / Scala 2.13; 10.x targets Spark 3.
libraryDependencies += "org.mongodb.spark" %% "mongo-spark-connector" % "11.0.0"

// Spark 4 runs on Java 17/21; isolate its runtime from sbt.
Compile / run / fork := true
Compile / run / javaOptions ++= Seq(
  "-Xmx2g", "--add-modules=jdk.incubator.vector",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "-Dio.netty.tryReflectionSetAccessible=true"
)

Test / run / fork := true
Test / run / javaOptions ++= (Compile / run / javaOptions).value
