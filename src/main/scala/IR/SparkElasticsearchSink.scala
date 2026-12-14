import com.fasterxml.jackson.databind.ObjectMapper

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

import scala.jdk.CollectionConverters._

object SparkElasticsearchSink {

  /* Load Elasticsearch configuration */

  case class Config(
                     url: String = sys.env
                       .getOrElse("ELASTICSEARCH_URL", "http://localhost:9200")
                       .stripSuffix("/"),

                     batchSize: Int = sys.env
                       .getOrElse("ELASTICSEARCH_BATCH_SIZE", "1000")
                       .toInt
                   ) {
    require(batchSize > 0, "Batch size must be positive")
  }

  /* Write Spark metrics using deterministic document IDs */

  def write(
             df: DataFrame,
             index: String,
             identityFields: Seq[String],
             config: Config = Config(),
             version: Option[Long] = None
           ): Unit = {

    require(!df.isStreaming, "Use foreachBatch for streaming DataFrames")

    require(identityFields.nonEmpty, "Identity fields are required")

    require(
      identityFields.forall(df.columns.contains),
      "Missing document identity fields"
    )

    require(
      version.forall(v => v >= 0 && v < Long.MaxValue),
      "Invalid document version"
    )

    verifyIndex(index, config)

    val invalidIdentity = identityFields
      .map(name => col(name).isNull)
      .reduce(_ || _)

    require(
      df.filter(invalidIdentity).limit(1).count() == 0,
      "Null document identity"
    )

    val documents = df.select(
      sha2(
        to_json(struct(identityFields.map(col): _*)),
        256
      ).alias("document_id"),

      to_json(
        struct(df.columns.map(col): _*),
        Map("ignoreNullFields" -> "false")
      ).alias("document_json")
    )

    documents.foreachPartition { rows: Iterator[Row] =>

      if (rows.hasNext) {

        val mapper = new ObjectMapper()

        val client = HttpClient.newBuilder()
          .connectTimeout(Duration.ofSeconds(10))
          .build()

        rows.grouped(config.batchSize).foreach { batch =>

          val payload = new StringBuilder

          batch.foreach { row =>

            val action = mapper.createObjectNode()
            val metadata = action.putObject("index")

            metadata.put("_index", index)
            metadata.put("_id", row.getString(0))

            version.foreach { v =>
              metadata.put("version", v + 1L)
              metadata.put("version_type", "external_gte")
            }

            payload.append(mapper.writeValueAsString(action))
            payload.append('\n')
            payload.append(row.getString(1))
            payload.append('\n')
          }

          val request = HttpRequest.newBuilder()
            .uri(URI.create(s"${config.url}/_bulk"))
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
            s"Bulk request failed: ${response.body()}"
          )

          val result = mapper.readTree(response.body())
          val items = result.path("items")

          require(
            items.isArray && items.size() == batch.size,
            "Invalid Elasticsearch bulk response"
          )

          items.elements().asScala.foreach { item =>

            val operation = item.path("index")
            val status = operation.path("status").asInt()

            val staleVersion =
              version.isDefined &&
                status == 409 &&
                operation.path("error").path("type").asText() ==
                  "version_conflict_engine_exception"

            require(
              (status >= 200 && status < 300) || staleVersion,
              s"Document indexing failed: $operation"
            )
          }
        }
      }
    }

    refresh(index, config)

    println(s"Spark metrics stored in Elasticsearch: $index")
  }

  /* Verify the target index */

  private def verifyIndex(index: String, config: Config): Unit = {

    val client = HttpClient.newHttpClient()

    val request = HttpRequest.newBuilder()
      .uri(URI.create(s"${config.url}/$index"))
      .timeout(Duration.ofSeconds(30))
      .method("HEAD", HttpRequest.BodyPublishers.noBody())
      .build()

    val response = client.send(
      request,
      HttpResponse.BodyHandlers.discarding()
    )

    require(
      response.statusCode() == 200,
      s"Target index unavailable: $index"
    )
  }

  /* Refresh indexed documents */

  private def refresh(index: String, config: Config): Unit = {

    val client = HttpClient.newHttpClient()
    val mapper = new ObjectMapper()

    val request = HttpRequest.newBuilder()
      .uri(URI.create(s"${config.url}/$index/_refresh"))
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

    val result = mapper.readTree(response.body())

    require(
      result.path("_shards").path("failed").asInt(-1) == 0,
      "Index refresh reported shard failures"
    )
  }
}