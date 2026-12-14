import org.apache.spark.sql.SparkSession
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import com.fasterxml.jackson.databind.ObjectMapper

object ElasticsearchSinkReplayTest {

  def main(args: Array[String]): Unit = {

    /* Initialize test configuration */
    val spark = SparkSession.builder()
      .appName("Elasticsearch Sink Replay Test")
      .master("local[2]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    val config = SparkElasticsearchSink.Config()
    val index = "campaigniq-sink-test"
    val client = HttpClient.newHttpClient()
    val mapper = new ObjectMapper()

    val identityFields = Seq(
      "dataset_id",
      "source",
      "campaign",
      "window_start_seconds",
      "window_end_seconds"
    )

    /* Create a test micro-batch */
    def writeBatch(batchId: Long, impressions: Long): Unit = {

      val batch = Seq(
        (
          "ir-replay-test",
          "streaming",
          "test-campaign",
          0L,
          300L,
          impressions,
          batchId
        )
      ).toDF(
        "dataset_id",
        "source",
        "campaign",
        "window_start_seconds",
        "window_end_seconds",
        "impressions",
        "batch_id"
      )

      SparkElasticsearchSink.write(
        batch,
        index,
        identityFields,
        config,
        Some(batchId)
      )
    }

    /* Validate stored document count and values */
    def verify(
                expectedBatch: Long,
                expectedImpressions: Long
              ): Unit = {

      val request = HttpRequest.newBuilder()
        .uri(URI.create(s"${config.url}/$index/_search"))
        .GET()
        .build()

      val response = client.send(
        request,
        HttpResponse.BodyHandlers.ofString()
      )

      require(response.statusCode() == 200)

      val result = mapper.readTree(response.body())
      val hits = result.path("hits")

      require(
        hits.path("total").path("value").asLong() == 1L,
        "Unexpected document count"
      )

      val document = hits.path("hits").get(0).path("_source")

      require(
        document.path("batch_id").asLong() == expectedBatch,
        "Unexpected batch ID"
      )

      require(
        document.path("impressions").asLong() == expectedImpressions,
        "Unexpected impressions value"
      )
    }

    try {

      /* Test initial micro-batch */
      writeBatch(0L, 10L)
      verify(0L, 10L)
      println("PASS: Initial micro-batch")

      /* Test identical micro-batch replay */
      writeBatch(0L, 10L)
      verify(0L, 10L)
      println("PASS: Same batch replay")

      /* Test newer micro-batch update */
      writeBatch(1L, 20L)
      verify(1L, 20L)
      println("PASS: Newer batch update")

      /* Test stale micro-batch protection */
      writeBatch(0L, 10L)
      verify(1L, 20L)
      println("PASS: Stale batch protection")

      println("All sink replay tests passed.")

    } finally {
      spark.stop()
    }
  }
}