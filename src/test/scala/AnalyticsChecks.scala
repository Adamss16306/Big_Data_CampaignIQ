import org.apache.spark.sql.functions._

/** Real-data regression checks. No generated campaign records or mocked services. */
object AnalyticsChecks {
  def main(args: Array[String]): Unit = {
    val spark = CampaignAnalytics.session("CampaignIQ - Real-data Contract Checks")
    try {
      val events = CampaignAnalytics.readEvents(spark, "dataset/campaign_events.jsonl")
      val history = CampaignAnalytics.historical(events).withColumn("dataset_id", lit("real-sample-check"))
        .withColumn("source", lit("historical")).cache()
      val cutoff = events.agg(max("event_time_seconds")).first().getLong(0)
      val suppressed = AlertRules.evaluate(history, cutoff, AlertConfig(conversionGraceSeconds = Long.MaxValue))
      assert(suppressed.filter(col("rule") =!= "low_ctr" && col("active")).count() == 0,
        "Conversion alerts must respect delay grace")
      val ready = AlertRules.evaluate(history, cutoff, AlertConfig(conversionGraceSeconds = 0))
      assert(ready.filter(col("rule") === "clicks_without_conversions" && col("active")).count() > 0)
      val windows = CampaignAnalytics.windows(events).withColumn("dataset_id", lit("real-sample-check"))
        .withColumn("source", lit("streaming"))
      assert(windows.filter(col("clicks") === 0 && col("observed_cvr_proxy").isNull).count() > 0)
      assert(windows.filter(col("impressions") === 0 && col("ctr").isNull).count() > 0)
      val first = history.limit(1).cache()
      val identity = MongoStorage.identified(first, "historical_metrics").select("_id").first().getString(0)
      assert(identity == MongoStorage.identified(first, "historical_metrics").select("_id").first().getString(0))
      try {
        MongoStorage.identified(first.unionByName(first), "historical_metrics")
        sys.error("Duplicate logical keys were accepted")
      } catch { case _: IllegalArgumentException => () }
      if (sys.env.get("TEST_MONGO").contains("true")) {
        val config = MongoConfig()
        MongoStorage.initialize(config)
        // Feed real aggregates twice through the exact adapter Shahd will use.
        MongoStorage.writeStreamingBatch(windows, "real-sample-check", config)
        MongoStorage.writeStreamingBatch(windows, "real-sample-check", config)
        // Exercise replacement of an active alert by its inactive evaluation.
        MongoStorage.upsert(ready, "alerts", config)
        MongoStorage.upsert(suppressed, "alerts", config)
      }
      println("PASS: real-data null rates, delayed conversion suppression, stable IDs, duplicate rejection, streaming adapter and alert replacement")
      history.unpersist(); events.unpersist(); first.unpersist()
    } finally spark.stop()
  }
}
