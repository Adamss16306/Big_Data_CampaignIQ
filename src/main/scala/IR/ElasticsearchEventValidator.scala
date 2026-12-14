import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

import scala.collection.mutable
import scala.io.Source
import scala.jdk.CollectionConverters._
import scala.util.Using

object ElasticsearchEventValidator {

  private val mapper = new ObjectMapper()

  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .build()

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
      .getOrElse("ELASTICSEARCH_VALIDATION_BATCH_SIZE", "1000")
      .toInt

    require(batchSize > 0, "Batch size must be positive")

    println("\n=== CampaignIQ Elasticsearch Validator ===")
    println(s"Input file: $inputPath")
    println(s"Index: $indexName")
    println(s"Batch size: $batchSize")

    val startTime = System.nanoTime()

    val seenIds = mutable.HashSet.empty[String]

    var expectedEvents = 0L
    var matchedDocuments = 0L
    var missingDocuments = 0L
    var mismatchedDocuments = 0L
    var duplicateSourceIds = 0L
    var batches = 0L

    /* Read source events in batches */

    Using.resource(Source.fromFile(inputPath, "UTF-8")) { source =>

      source.getLines()
        .filter(_.trim.nonEmpty)
        .grouped(batchSize)
        .foreach { batch =>

          val expected = batch.map { line =>

            val event = mapper.readTree(line)
            val id = event.path("event_id")

            require(
              id.isTextual && id.asText().nonEmpty,
              "Missing or invalid event_id"
            )

            val eventId = id.asText()

            if (!seenIds.add(eventId)) {
              duplicateSourceIds += 1
            }

            expectedEvents += 1

            (eventId, event)
          }

          /* Retrieve indexed documents */

          val requestBody = mapper.createObjectNode()
          val ids = requestBody.putArray("ids")

          expected.foreach { case (id, _) =>
            ids.add(id)
          }

          val response = sendRequest(
            "POST",
            s"$elasticsearchUrl/$indexName/_mget",
            Some(mapper.writeValueAsString(requestBody))
          )

          val documents = response.path("docs")

          require(
            documents.isArray &&
              documents.size() == expected.size,
            "Invalid multi-get response"
          )

          /* Compare source and indexed documents */

          expected.zip(documents.elements().asScala.toSeq)
            .foreach { case ((expectedId, expectedEvent), document) =>

              require(
                !document.has("error"),
                s"Document retrieval failed: $document"
              )

              require(
                document.path("_id").asText() == expectedId,
                "Unexpected document ID"
              )

              if (!document.path("found").asBoolean()) {

                missingDocuments += 1
                println(s"Missing document: $expectedId")

              } else if (
                !expectedEvent.equals(document.path("_source"))
              ) {

                mismatchedDocuments += 1
                println(s"Content mismatch: $expectedId")

              } else {

                matchedDocuments += 1
              }
            }

          batches += 1

          println(
            s"Batch $batches | " +
              s"Checked: $expectedEvents | " +
              s"Matched: $matchedDocuments | " +
              s"Missing: $missingDocuments | " +
              s"Mismatched: $mismatchedDocuments"
          )
        }
    }

    /* Verify total indexed documents */

    val countResponse = sendRequest(
      "GET",
      s"$elasticsearchUrl/$indexName/_count"
    )

    require(
      countResponse.path("_shards")
        .path("failed").asInt(-1) == 0,
      "Count request reported shard failures"
    )

    require(
      countResponse.path("count").isIntegralNumber,
      "Invalid count response"
    )

    val indexedDocuments =
      countResponse.path("count").asLong()

    val uniqueSourceIds = seenIds.size.toLong

    val foundUniqueDocuments =
      uniqueSourceIds - missingDocuments

    val unexpectedDocuments =
      indexedDocuments - foundUniqueDocuments

    val elapsedSeconds =
      (System.nanoTime() - startTime) / 1e9

    /* Print validation results */

    println("\n=== Validation Summary ===")
    println(s"Total batches: $batches")
    println(s"Expected events: $expectedEvents")
    println(s"Unique source IDs: $uniqueSourceIds")
    println(s"Indexed documents: $indexedDocuments")
    println(s"Matched documents: $matchedDocuments")
    println(s"Missing documents: $missingDocuments")
    println(s"Unexpected documents: $unexpectedDocuments")
    println(s"Duplicate source IDs: $duplicateSourceIds")
    println(s"Content mismatches: $mismatchedDocuments")
    println(f"Validation time: $elapsedSeconds%.2f seconds")

    require(expectedEvents > 0, "Source file is empty")

    require(
      duplicateSourceIds == 0,
      "Duplicate source IDs detected"
    )

    require(
      missingDocuments == 0,
      "Missing documents detected"
    )

    require(
      unexpectedDocuments == 0,
      "Unexpected documents detected"
    )

    require(
      mismatchedDocuments == 0,
      "Content mismatches detected"
    )

    require(
      matchedDocuments == expectedEvents,
      "Not all source events matched"
    )

    require(
      indexedDocuments == expectedEvents,
      "Document count mismatch"
    )

    println("\nAll validation checks passed.")
  }

  /* Execute Elasticsearch HTTP requests */

  private def sendRequest(
                           method: String,
                           url: String,
                           body: Option[String] = None
                         ): JsonNode = {

    val builder = HttpRequest.newBuilder()
      .uri(URI.create(url))
      .timeout(Duration.ofSeconds(60))

    val request = body match {

      case Some(content) =>
        builder
          .header("Content-Type", "application/json")
          .method(
            method,
            HttpRequest.BodyPublishers.ofString(content)
          )
          .build()

      case None =>
        builder
          .method(
            method,
            HttpRequest.BodyPublishers.noBody()
          )
          .build()
    }

    val response = client.send(
      request,
      HttpResponse.BodyHandlers.ofString()
    )

    require(
      response.statusCode() == 200,
      s"HTTP ${response.statusCode()}: ${response.body()}"
    )

    mapper.readTree(response.body())
  }
}