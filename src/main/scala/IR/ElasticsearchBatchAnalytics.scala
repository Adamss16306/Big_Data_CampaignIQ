import org.apache.spark.sql.functions._

object ElasticsearchBatchAnalytics {

  def main(args: Array[String]): Unit = {

    /* Load configuration */

    val inputPath = args.headOption
      .orElse(sys.env.get("CRITEO_EVENTS_PATH"))
      .getOrElse("dataset/campaign_events_demo.jsonl")

    val metricsIndex = sys.env.getOrElse(
      "ELASTICSEARCH_BATCH_METRICS_INDEX",
      "campaigniq-batch-metrics"
    )

    val windowsIndex = sys.env.getOrElse(
      "ELASTICSEARCH_BATCH_WINDOWS_INDEX",
      "campaigniq-batch-windows"
    )

    val config = SparkElasticsearchSink.Config()

    val spark = CampaignAnalytics.session(
      "CampaignIQ Elasticsearch Batch Analytics"
    )

    try {

      /* Read and validate the shared dataset */

      val events = CampaignAnalytics.readEvents(
        spark,
        inputPath
      )

      val datasetId = CampaignAnalytics.fingerprint(inputPath)

      println("\n=== Elasticsearch Batch Analytics ===")
      println(s"Input: $inputPath")
      println(s"Dataset ID: $datasetId")
      println(s"Total events: ${events.count()}")

      /* Calculate historical campaign metrics */

      val historical = CampaignAnalytics.historical(events)
        .withColumn("dataset_id", lit(datasetId))
        .withColumn("source", lit("historical"))
        .withColumn("unique_users_method", lit("exact"))
        .cache()

      /* Calculate historical window metrics */

      val windows = CampaignAnalytics.windows(events)
        .withColumn("dataset_id", lit(datasetId))
        .withColumn("source", lit("batch_reference"))
        .withColumn("unique_users_method", lit("exact"))
        .withColumn(
          "window_start",
          timestamp_seconds(col("window_start_seconds"))
        )
        .withColumn(
          "window_end",
          timestamp_seconds(col("window_end_seconds"))
        )
        .cache()

      val historicalCount = historical.count()
      val windowCount = windows.count()

      /* Store historical campaign metrics */

      SparkElasticsearchSink.write(
        historical,
        metricsIndex,
        Seq("dataset_id", "source", "campaign"),
        config
      )

      /* Store historical window metrics */

      SparkElasticsearchSink.write(
        windows,
        windowsIndex,
        Seq(
          "dataset_id",
          "source",
          "campaign",
          "window_start_seconds",
          "window_end_seconds"
        ),
        config
      )

      /* Display analytics summary */

      println("\n=== Batch Analytics Summary ===")
      println(s"Dataset ID: $datasetId")
      println(s"Historical campaign documents: $historicalCount")
      println(s"Historical window documents: $windowCount")

      historical.agg(
        sum("impressions").alias("total_impressions"),
        sum("clicks").alias("total_clicks"),
        sum("conversions").alias("total_conversions"),
        sum("total_cost").alias("total_cost")
      ).show(false)

      historical
        .orderBy(col("impressions").desc)
        .select(
          "campaign",
          "impressions",
          "clicks",
          "conversions",
          "unique_impression_users",
          "ctr",
          "observed_cvr_proxy"
        )
        .show(10, false)

      historical.unpersist()
      windows.unpersist()
      events.unpersist()

      println("\nBatch analytics completed successfully.")

    } finally {
      spark.stop()
    }
  }
}