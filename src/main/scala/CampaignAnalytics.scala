import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.nio.file.{Files, Paths}
import java.security.MessageDigest

/** Shared contract for historical analysis and the streaming Mongo sink. Rates are fractions. */
object CampaignAnalytics {
  val eventSchema: StructType = StructType(Seq(
    StructField("event_id", StringType), StructField("event_type", StringType),
    StructField("event_time_seconds", LongType), StructField("uid", StringType),
    StructField("campaign", StringType), StructField("cost", DoubleType)))

  def session(name: String): SparkSession = {
    val spark = SparkSession.builder().appName(name)
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "4"))
      .config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  def fingerprint(path: String): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val in = Files.newInputStream(Paths.get(path))
    try {
      val bytes = new Array[Byte](65536)
      var n = in.read(bytes)
      while (n != -1) { digest.update(bytes, 0, n); n = in.read(bytes) }
    } finally in.close()
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }

  def readEvents(spark: SparkSession, path: String): DataFrame = {
    val events = spark.read.schema(eventSchema).option("mode", "FAILFAST").json(path).cache()
    require(events.count() > 0, "Event file is empty")
    val invalid = events.filter(
      col("event_id").isNull || length(trim(col("event_id"))) === 0 ||
      col("campaign").isNull || length(trim(col("campaign"))) === 0 ||
      col("uid").isNull || length(trim(col("uid"))) === 0 ||
      col("event_time_seconds").isNull || col("event_time_seconds") < 0 ||
      col("event_type").isNull || !col("event_type").isin("impression", "click", "conversion") ||
      (col("event_type") === "impression" &&
        (col("cost").isNull || isnan(col("cost")) || col("cost") < 0 || col("cost") > Double.MaxValue)))
    require(invalid.limit(1).count() == 0, "Invalid event: check IDs, type, time, campaign, user and impression cost")
    require(events.groupBy("event_id").count().filter(col("count") > 1).limit(1).count() == 0,
      "Duplicate event IDs; replay inputs must contain each event once")
    events
  }

  def withRates(df: DataFrame): DataFrame = df
    .withColumn("ctr", when(col("impressions") > 0, col("clicks").cast("double") / col("impressions")))
    .withColumn("observed_cvr_proxy", when(col("clicks") > 0, col("conversions").cast("double") / col("clicks")))

  def historical(events: DataFrame): DataFrame = {
    events.createOrReplaceTempView("campaign_events_analytics")
    val counts = events.sparkSession.sql("""
      SELECT campaign,
        SUM(CASE WHEN event_type = 'impression' THEN 1 ELSE 0 END) AS impressions,
        SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS clicks,
        SUM(CASE WHEN event_type = 'conversion' THEN 1 ELSE 0 END) AS conversions,
        COUNT(DISTINCT CASE WHEN event_type = 'impression' THEN uid END) AS unique_impression_users,
        SUM(CASE WHEN event_type = 'impression' THEN cost ELSE 0.0 END) AS total_cost,
        MIN(event_time_seconds) AS first_event_seconds,
        MAX(event_time_seconds) AS last_event_seconds,
        MAX(CASE WHEN event_type = 'impression' THEN event_time_seconds END) AS last_impression_seconds
      FROM campaign_events_analytics GROUP BY campaign
    """)
    withRates(counts)
      .withColumn("impression_rank", dense_rank().over(Window.orderBy(col("impressions").desc)))
      .withColumn("ctr_rank", when(col("ctr").isNotNull,
        dense_rank().over(Window.orderBy(col("ctr").desc_nulls_last))))
      .withColumn("cvr_rank", when(col("observed_cvr_proxy").isNotNull,
        dense_rank().over(Window.orderBy(col("observed_cvr_proxy").desc_nulls_last))))
  }

  /** Batch reference for Shahd's 300-second event-time aggregation; never labelled live. */
  def windows(events: DataFrame): DataFrame = {
    val timed = events.withColumn("window_start_seconds", floor(col("event_time_seconds") / 300).cast("long") * 300)
    withRates(timed.groupBy("campaign", "window_start_seconds").agg(
      sum(when(col("event_type") === "impression", 1L).otherwise(0L)).as("impressions"),
      sum(when(col("event_type") === "click", 1L).otherwise(0L)).as("clicks"),
      sum(when(col("event_type") === "conversion", 1L).otherwise(0L)).as("conversions"),
      countDistinct(when(col("event_type") === "impression", col("uid"))).as("unique_impression_users"),
      sum(when(col("event_type") === "impression", col("cost")).otherwise(0.0)).as("total_cost")))
      .withColumn("window_end_seconds", col("window_start_seconds") + 300)
  }

  def writeJson(df: DataFrame, path: String): Unit = df.write.mode("overwrite")
    .option("ignoreNullFields", "false").json(path)
}

object HistoricalAnalysis {
  def main(args: Array[String]): Unit = {
    require(args.length <= 2, "Usage: HistoricalAnalysis [events.jsonl] [output-directory]")
    val input = args.headOption.getOrElse("dataset/campaign_events.jsonl")
    val output = args.lift(1).getOrElse("analytics-output")
    val spark = CampaignAnalytics.session("CampaignIQ - Historical Analysis")
    try {
      val events = CampaignAnalytics.readEvents(spark, input)
      val datasetId = CampaignAnalytics.fingerprint(input)
      val cutoff = events.agg(max("event_time_seconds")).first().getLong(0)
      val history = CampaignAnalytics.historical(events).withColumn("dataset_id", lit(datasetId))
        .withColumn("source", lit("historical")).cache()
      val windows = CampaignAnalytics.windows(events).withColumn("dataset_id", lit(datasetId))
        .withColumn("source", lit("batch_reference"))
      CampaignAnalytics.writeJson(history.orderBy("campaign"), s"$output/historical_metrics")
      CampaignAnalytics.writeJson(windows, s"$output/window_metrics")
      CampaignAnalytics.writeJson(AlertRules.evaluate(history, cutoff, AlertConfig.fromEnv()), s"$output/alerts")
      history.orderBy(col("impressions").desc, col("campaign")).show(20, false)
      println(s"dataset_id=$datasetId; outputs=$output; event_time_cutoff=$cutoff")
      events.unpersist(); history.unpersist()
    } finally spark.stop()
  }
}
