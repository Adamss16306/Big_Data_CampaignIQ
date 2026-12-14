name := "CampaignIQ"

version := "0.1.0"

scalaVersion := "2.13.16"

libraryDependencies +=
  "org.apache.spark" %% "spark-sql" % "4.0.1"

libraryDependencies += "org.apache.kafka" % "kafka-clients" % "3.9.1"
// C06 uses the Java driver to store exported batch JSON; no Spark-MongoDB connector.
libraryDependencies += "org.mongodb" % "mongodb-driver-sync" % "5.1.4"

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

// Preserve the streaming connector and focused tests from Shahd.
libraryDependencies += "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.0.1"
libraryDependencies += "org.scalatest" %% "scalatest-funsuite" % "3.2.19" % Test
