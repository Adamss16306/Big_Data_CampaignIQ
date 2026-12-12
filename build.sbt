
name := "CampaignIQ"

version := "0.1.0"

scalaVersion := "2.13.16"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "4.0.1",
  "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.0.1",
  "org.apache.kafka" % "kafka-clients" % "3.9.1",
  "org.scalatest" %% "scalatest-funsuite" % "3.2.19" % Test
)
