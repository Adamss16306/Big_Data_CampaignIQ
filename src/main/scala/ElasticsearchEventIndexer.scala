import com.fasterxml.jackson.databind.ObjectMapper

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

import scala.io.Source
import scala.jdk.CollectionConverters._
import scala.util.Using

object ElasticsearchEventIndexer {

  private val mapper = new ObjectMapper()

  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .build()

  case class BatchResult(
                          successful: Long,
                          failed: Long,
                          created: Long,
                          updated: Long
                        )

  def main(args: Array[String]): Unit = {

    /* Load configuration */

    val inputPath = args.headOption
      .orElse(sys.env.get("CRITEO_EVENTS_PATH"))
      .getOrElse("dataset/campaign_events.jsonl")

    val elasticsearchUrl = sys.env
      .getOrElse("ELASTICSEARCH_URL", "http://localhost:9200")
      .stripSuffix("/")

    val indexName = sys.env
      .getOrElse("ELASTICSEARCH_INDEX", "campaigniq-events")

    val batchSize = sys.env
      .getOrElse("ELASTICSEARCH_BATCH_SIZE", "1000")
      .toInt

    val maxEvents = sys.env
      .getOrElse("ELASTICSEARCH_MAX_EVENTS", Int.MaxValue.toString)
      .toInt

    require(batchSize > 0, "Batch size must be positive")
    require(maxEvents > 0, "Max events must be positive")

    println("\n=== CampaignIQ Elasticsearch Indexer ===")
    println(s"Input file: $inputPath")
    println(s"Elasticsearch: $elasticsearchUrl")
    println(s"Index: $indexName")
    println(s"Batch size: $batchSize")
    println(s"Max events: $maxEvents")

    /* Verify target index */

    val indexRequest = HttpRequest.newBuilder()
      .uri(URI.create(s"$elasticsearchUrl/$indexName"))
      .timeout(Duration.ofSeconds(30))
      .method("HEAD", HttpRequest.BodyPublishers.noBody())
      .build()

    val indexResponse = client.send(
      indexRequest,
      HttpResponse.BodyHandlers.discarding()
    )

    require(
      indexResponse.statusCode() == 200,
      s"Target index unavailable: HTTP ${indexResponse.statusCode()}"
    )

    val initialCount = getDocumentCount(
      elasticsearchUrl,
      indexName
    )

    println(s"Initial document count: $initialCount")

    var submitted = 0L
    var successful = 0L
    var failed = 0L
    var created = 0L
    var updated = 0L
    var batches = 0L

    val startTime = System.nanoTime()

    /* Read and index events in batches */

    Using.resource(Source.fromFile(inputPath, "UTF-8")) { source =>

      source.getLines()
        .filter(_.trim.nonEmpty)
        .take(maxEvents)
        .grouped(batchSize)
        .foreach { batch =>

          val result = indexBatch(
            elasticsearchUrl,
            indexName,
            batch
          )

          batches += 1
          submitted += batch.size
          successful += result.successful
          failed += result.failed
          created += result.created
          updated += result.updated

          println(
            s"Batch $batches | " +
              s"Submitted: ${batch.size} | " +
              s"Successful: ${result.successful} | " +
              s"Failed: ${result.failed}"
          )
        }
    }

    /* Refresh and verify document count */

    refreshIndex(elasticsearchUrl, indexName)

    val elapsedSeconds =
      (System.nanoTime() - startTime) / 1e9

    val finalCount = getDocumentCount(
      elasticsearchUrl,
      indexName
    )

    val throughput =
      if (elapsedSeconds > 0)
        successful / elapsedSeconds
      else 0.0

    /* Print indexing results */

    println("\n=== Indexing Summary ===")
    println(s"Total batches: $batches")
    println(s"Submitted events: $submitted")
    println(s"Successful events: $successful")
    println(s"Failed events: $failed")
    println(s"Created documents: $created")
    println(s"Updated documents: $updated")
    println(s"Initial document count: $initialCount")
    println(s"Final document count: $finalCount")
    println(f"Execution time: $elapsedSeconds%.2f seconds")
    println(f"Indexing throughput: $throughput%.2f events/sec")

    require(submitted > 0, "No events were submitted")
    require(failed == 0, "Some indexing operations failed")

    require(
      successful == submitted,
      "Submitted and successful counts do not match"
    )

    require(
      finalCount == initialCount + created,
      "Unexpected final document count"
    )

    println("\nAll indexing checks passed.")
  }

  /* Send a batch using the Bulk API */

  private def indexBatch(
                          elasticsearchUrl: String,
                          indexName: String,
                          batch: Seq[String]
                        ): BatchResult = {

    val payload = new StringBuilder

    batch.foreach { event =>

      val eventJson = mapper.readTree(event)
      val eventId = eventJson.path("event_id")

      require(
        eventId.isTextual && eventId.asText().nonEmpty,
        "Missing or invalid event_id"
      )

      val action = mapper.createObjectNode()
      val metadata = action.putObject("index")

      metadata.put("_index", indexName)
      metadata.put("_id", eventId.asText())

      payload.append(mapper.writeValueAsString(action))
      payload.append('\n')
      payload.append(event.trim)
      payload.append('\n')
    }

    val request = HttpRequest.newBuilder()
      .uri(URI.create(s"$elasticsearchUrl/_bulk"))
      .timeout(Duration.ofSeconds(60))
      .header("Content-Type", "application/x-ndjson")
      .POST(
        HttpRequest.BodyPublishers.ofString(payload.toString)
      )
      .build()

    val response = client.send(
      request,
      HttpResponse.BodyHandlers.ofString()
    )

    require(
      response.statusCode() == 200,
      s"Bulk request failed: HTTP ${response.statusCode()} " +
        response.body()
    )

    val responseJson = mapper.readTree(response.body())
    val items = responseJson.path("items")

    require(
      items.isArray && items.size() == batch.size,
      "Invalid bulk response"
    )

    var successful = 0L
    var failed = 0L
    var created = 0L
    var updated = 0L

    /* Validate individual indexing operations */

    items.elements().asScala.foreach { item =>

      val operation = item.path("index")
      val status = operation.path("status").asInt()
      val result = operation.path("result").asText()

      if (status >= 200 && status < 300) {

        successful += 1

        if (result == "created") created += 1
        else if (result == "updated") updated += 1

      } else {

        failed += 1

        println(
          s"Failed document: ${operation.path("_id").asText()} | " +
            s"Status: $status | " +
            s"Error: ${operation.path("error")}"
        )
      }
    }

    BatchResult(successful, failed, created, updated)
  }

  /* Refresh the target index */

  private def refreshIndex(
                            elasticsearchUrl: String,
                            indexName: String
                          ): Unit = {

    val request = HttpRequest.newBuilder()
      .uri(URI.create(s"$elasticsearchUrl/$indexName/_refresh"))
      .timeout(Duration.ofSeconds(30))
      .POST(HttpRequest.BodyPublishers.noBody())
      .build()

    val response = client.send(
      request,
      HttpResponse.BodyHandlers.ofString()
    )

    require(
      response.statusCode() == 200,
      s"Index refresh failed: ${response.body()}"
    )

    val json = mapper.readTree(response.body())

    require(
      json.path("_shards").path("failed").asInt(-1) == 0,
      "Index refresh reported shard failures"
    )
  }

  /* Retrieve the current document count */

  private def getDocumentCount(
                                elasticsearchUrl: String,
                                indexName: String
                              ): Long = {

    val request = HttpRequest.newBuilder()
      .uri(URI.create(s"$elasticsearchUrl/$indexName/_count"))
      .timeout(Duration.ofSeconds(30))
      .GET()
      .build()

    val response = client.send(
      request,
      HttpResponse.BodyHandlers.ofString()
    )

    require(
      response.statusCode() == 200,
      s"Count request failed: ${response.body()}"
    )

    val json = mapper.readTree(response.body())

    require(
      json.path("_shards").path("failed").asInt(-1) == 0,
      "Count request reported shard failures"
    )

    require(
      json.path("count").isIntegralNumber,
      "Invalid count response"
    )

    json.path("count").asLong()
  }
}