import org.apache.spark.sql.functions._

/** Batch reference for persisted HLL values; the Python oracle separately checks raw counts. */
object LivePipelineReference {
  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: LivePipelineReference events.jsonl output-directory")
    val spark = CampaignAnalytics.session("CampaignIQ - live integration reference")
    try {
      val raw = spark.read.text(args(0)).select(col("value").as("raw_json"))
      val (valid, invalid) = CampaignMetrics.parseAndValidate(raw)
      require(invalid.count() == 0, "Real reference sample contains invalid events")
      CampaignAnalytics.writeJson(CampaignMetrics.aggregateMetrics(valid, useWatermark = false)
        .withColumn("window_start_seconds", unix_seconds(col("window_start"))), args(1))
    } finally spark.stop()
  }
}
