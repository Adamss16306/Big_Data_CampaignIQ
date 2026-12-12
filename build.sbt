name := "CampaignIQ"

version := "0.1.0"

scalaVersion := "2.13.16"

libraryDependencies +=
  "org.apache.spark" %% "spark-sql" % "4.0.1"

libraryDependencies +=
  "org.apache.kafka" % "kafka-clients" % "4.0.1"

/* Run applications in a separate JVM */

Compile / run / fork := true