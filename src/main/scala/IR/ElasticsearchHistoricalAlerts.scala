import org.apache.spark.sql.functions._

object ElasticsearchHistoricalAlerts {

  def main(args: Array[String]): Unit = {

    /* Load historical alert configuration */

    val inputPath = args.headOption.getOrElse(
      sys.env.getOrElse(
        "CRITEO_EVENTS_PATH",
        "dataset/campaign_events_demo.jsonl"
      )
    )

    val index = sys.env.getOrElse(
      "ELASTICSEARCH_ALERTS_INDEX",
      "campaigniq-alerts"
    )

    val config = SparkElasticsearchSink.Config()
    val alertConfig = AlertConfig.fromEnv()

    val spark = CampaignAnalytics.session(
      "CampaignIQ Elasticsearch Historical Alerts"
    )

    try {

      /* Load historical campaign data */

      val events = CampaignAnalytics.readEvents(
        spark,
        inputPath
      )

      val datasetId =
        CampaignAnalytics.fingerprint(inputPath)

      val cutoff = events
        .agg(max("event_time_seconds"))
        .first()
        .getLong(0)

      val metrics = CampaignAnalytics
        .historical(events)
        .withColumn("dataset_id", lit(datasetId))
        .withColumn("source", lit("historical"))

      /* Evaluate campaign alert rules */

      val alerts = AlertRules
        .evaluate(metrics, cutoff, alertConfig)
        .select(
          "dataset_id",
          "source",
          "campaign",
          "rule",
          "status",
          "active",
          "conversion_mature",
          "impressions",
          "clicks",
          "conversions",
          "total_cost",
          "last_impression_seconds",
          "ctr",
          "observed_cvr_proxy",
          "observed_value",
          "minimum_count",
          "threshold",
          "observed_through_seconds",
          "conversion_grace_seconds",
          "explanation"
        )
        .cache()

      /* Store historical alert evaluations */

      val alertCount = alerts.count()

      require(alertCount > 0, "No alerts generated")

      SparkElasticsearchSink.write(
        alerts,
        index,
        Seq(
          "dataset_id",
          "source",
          "campaign",
          "rule"
        ),
        config,
        Some(cutoff)
      )

      /* Display historical alert summary */

      println("\n=== Elasticsearch Historical Alerts ===")
      println(s"Dataset ID: $datasetId")
      println(s"Observed through: $cutoff")
      println(s"Alert evaluations: $alertCount")

      alerts.groupBy("rule", "status")
        .count()
        .orderBy("rule", "status")
        .show(50, false)

      alerts.unpersist()
      events.unpersist()

    } finally {
      spark.stop()
    }
  }
}