import com.fasterxml.jackson.databind.ObjectMapper

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

object ElasticsearchStreamingAlerts {

  case class CampaignTotals(
                             campaign: String,
                             impressions: Long,
                             clicks: Long,
                             conversions: Long,
                             total_cost: Double,
                             last_impression_seconds: Option[Long]
                           )

  def main(args: Array[String]): Unit = {

    /* Load streaming alert configuration */

    val datasetId = sys.env.getOrElse(
      "STREAM_DATASET_ID",
      ""
    )

    require(
      datasetId.trim.nonEmpty,
      "Set STREAM_DATASET_ID"
    )

    val metricsIndex = sys.env.getOrElse(
      "ELASTICSEARCH_STREAMING_INDEX",
      "campaigniq-streaming-metrics"
    )

    val spark = CampaignAnalytics.session(
      "CampaignIQ Elasticsearch Streaming Alerts"
    )

    try {
      evaluateAndStore(
        spark,
        datasetId,
        metricsIndex,
        SparkElasticsearchSink.Config()
      )
    } finally {
      spark.stop()
    }
  }

  def evaluateAndStore(
                        spark: SparkSession,
                        datasetId: String,
                        metricsIndex: String,
                        config: SparkElasticsearchSink.Config
                      ): Unit = {

    import spark.implicits._

    /* Load alert configuration */

    val alertsIndex = sys.env.getOrElse(
      "ELASTICSEARCH_ALERTS_INDEX",
      "campaigniq-alerts"
    )

    val alertConfig = AlertConfig.fromEnv()

    val mapper = new ObjectMapper()
    val client = HttpClient.newHttpClient()

    val campaigns = ArrayBuffer.empty[CampaignTotals]

    var afterKey: Option[
      com.fasterxml.jackson.databind.JsonNode
    ] = None

    var finished = false
    var cutoff = 0L

    /* Aggregate persisted streaming windows */

    while (!finished) {

      val body = mapper.createObjectNode()

      body.put("size", 0)

      val filters = body
        .putObject("query")
        .putObject("bool")
        .putArray("filter")

      filters.addObject()
        .putObject("term")
        .put("dataset_id", datasetId)

      filters.addObject()
        .putObject("term")
        .put("source", "streaming")

      val aggs = body.putObject("aggs")

      aggs.putObject("observed_through")
        .putObject("max")
        .put("field", "observed_through_seconds")

      val campaignAgg =
        aggs.putObject("campaigns")

      val composite =
        campaignAgg.putObject("composite")

      composite.put("size", 1000)

      composite.putArray("sources")
        .addObject()
        .putObject("campaign")
        .putObject("terms")
        .put("field", "campaign")

      afterKey.foreach { key =>
        composite.set[
          com.fasterxml.jackson.databind.JsonNode
        ]("after", key)
      }

      val metrics = campaignAgg.putObject("aggs")

      Seq(
        "impressions",
        "clicks",
        "conversions",
        "total_cost"
      ).foreach { field =>
        metrics.putObject(field)
          .putObject("sum")
          .put("field", field)
      }

      metrics.putObject("last_impression")
        .putObject("max")
        .put("field", "last_impression_seconds")

      val request = HttpRequest.newBuilder()
        .uri(
          URI.create(
            s"${config.url}/$metricsIndex/_search"
          )
        )
        .timeout(Duration.ofSeconds(60))
        .header("Content-Type", "application/json")
        .POST(
          HttpRequest.BodyPublishers.ofString(
            mapper.writeValueAsString(body)
          )
        )
        .build()

      val response = client.send(
        request,
        HttpResponse.BodyHandlers.ofString()
      )

      require(
        response.statusCode() == 200,
        s"Search failed: ${response.body()}"
      )

      val result = mapper.readTree(response.body())

      require(
        !result.path("timed_out").asBoolean(true) &&
          result.path("_shards")
            .path("failed").asInt(-1) == 0,
        "Incomplete Elasticsearch search"
      )

      val aggregations =
        result.path("aggregations")

      val observed = aggregations
        .path("observed_through")
        .path("value")

      if (observed.isNumber) {
        cutoff = math.max(
          cutoff,
          observed.asLong()
        )
      }

      val page =
        aggregations.path("campaigns")

      val buckets =
        page.path("buckets")

      require(
        buckets.isArray,
        "Missing campaign aggregation"
      )

      buckets.elements().asScala.foreach { bucket =>

        val lastImpression =
          bucket.path("last_impression").path("value")

        campaigns += CampaignTotals(
          bucket.path("key")
            .path("campaign").asText(),

          bucket.path("impressions")
            .path("value").asLong(),

          bucket.path("clicks")
            .path("value").asLong(),

          bucket.path("conversions")
            .path("value").asLong(),

          bucket.path("total_cost")
            .path("value").asDouble(),

          if (lastImpression.isNumber)
            Some(lastImpression.asLong())
          else
            None
        )
      }

      val next = page.path("after_key")

      if (buckets.isEmpty || next.isMissingNode ||
        next.isNull) {
        finished = true
      } else {
        require(
          !afterKey.contains(next),
          "Repeated composite pagination key"
        )

        afterKey = Some(next)
      }
    }

    /* Evaluate alerts from campaign totals */

    if (campaigns.isEmpty) {
      println("No streaming campaign metrics found")
      return
    }

    val metrics = campaigns.toSeq.toDF()
      .withColumn("dataset_id", lit(datasetId))
      .withColumn("source", lit("streaming"))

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

    try {

      /* Persist current streaming alert states */

      val alertCount = alerts.count()

      SparkElasticsearchSink.write(
        alerts,
        alertsIndex,
        Seq(
          "dataset_id",
          "source",
          "campaign",
          "rule"
        ),
        config,
        Some(cutoff)
      )

      println("\n=== Elasticsearch Streaming Alerts ===")
      println(s"Dataset ID: $datasetId")
      println(s"Campaigns: ${campaigns.size}")
      println(s"Observed through: $cutoff")
      println(s"Alert evaluations: $alertCount")

      alerts.groupBy("rule", "status")
        .count()
        .orderBy("rule", "status")
        .show(50, false)

    } finally {
      alerts.unpersist()
    }
  }
}