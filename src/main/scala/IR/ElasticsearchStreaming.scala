import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object ElasticsearchStreaming {

  def main(args: Array[String]): Unit = {

    /* Load streaming configuration */

    val source = sys.env
      .getOrElse("STREAM_SOURCE", "kafka")
      .toLowerCase

    val datasetId = sys.env
      .getOrElse("STREAM_DATASET_ID", "")

    val checkpointRoot = sys.env.getOrElse(
      "STREAM_CHECKPOINT_PATH",
      "checkpoints/ir"
    )

    val index = sys.env.getOrElse(
      "ELASTICSEARCH_STREAMING_INDEX",
      "campaigniq-streaming-metrics"
    )

    val availableNow = sys.env
      .getOrElse("STREAM_AVAILABLE_NOW", "false")
      .toBoolean

    require(datasetId.trim.nonEmpty, "Set STREAM_DATASET_ID")

    require(
      Set("file", "kafka").contains(source),
      "Unsupported streaming source"
    )

    val config = SparkElasticsearchSink.Config()

    val trigger =
      if (availableNow) Trigger.AvailableNow()
      else Trigger.ProcessingTime("10 seconds")

    /* Initialize Spark */

    val spark = SparkSession.builder()
      .appName("CampaignIQ Elasticsearch Streaming")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      /* Read streaming events */

      val rawEvents = source match {

        case "file" =>

          spark.readStream
            .format("text")
            .load(
              sys.env.getOrElse(
                "STREAM_INPUT_PATH",
                "dataset/stream-input"
              )
            )
            .select(col("value").alias("raw_json"))

        case "kafka" =>

          spark.readStream
            .format("kafka")
            .option(
              "kafka.bootstrap.servers",
              sys.env.getOrElse(
                "KAFKA_BOOTSTRAP_SERVERS",
                "localhost:9092"
              )
            )
            .option(
              "subscribe",
              sys.env.getOrElse(
                "KAFKA_TOPIC",
                "campaign_events"
              )
            )
            .option("startingOffsets", "earliest")
            .option(
              "maxOffsetsPerTrigger",
              sys.env.getOrElse(
                "KAFKA_MAX_OFFSETS_PER_TRIGGER",
                "3000"
              )
            )
            .load()
            .select(
              col("value").cast("string").alias("raw_json")
            )
      }

      /* Reuse existing validation and aggregation logic */

      val (validEvents, invalidEvents) =
        CampaignMetrics.parseAndValidate(rawEvents)

      val metrics =
        CampaignMetrics.aggregateMetrics(validEvents)

      val checkpointBase =
        s"$checkpointRoot/$datasetId/$source"

      /* Monitor invalid events */

      val invalidQuery = invalidEvents.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option(
          "checkpointLocation",
          s"$checkpointBase/invalid"
        )
        .trigger(trigger)
        .start()

      /* Store streaming metrics in Elasticsearch */

      val metricsQuery = metrics.writeStream
        .outputMode("update")
        .option(
          "checkpointLocation",
          s"$checkpointBase/metrics"
        )
        .trigger(trigger)
        .foreachBatch { (batch: DataFrame, batchId: Long) =>

          val output = batch
            .withColumn("dataset_id", lit(datasetId))
            .withColumn("source", lit("streaming"))
            .withColumn("unique_users_method", lit("hll"))
            .withColumn("batch_id", lit(batchId))
            .withColumn(
              "window_start_seconds",
              unix_seconds(col("window_start"))
            )
            .withColumn(
              "window_end_seconds",
              unix_seconds(col("window_end"))
            )
            .persist()

          try {

            val count = output.count()

            if (count > 0) {

              SparkElasticsearchSink.write(
                output,
                index,
                Seq(
                  "dataset_id",
                  "source",
                  "campaign",
                  "window_start_seconds",
                  "window_end_seconds"
                ),
                config,
                Some(batchId)
              )
              /* Evaluate and persist streaming alerts */

              ElasticsearchStreamingAlerts.evaluateAndStore(
                spark,
                datasetId,
                index,
                config
              )
            }

            println(
              s"Micro-batch $batchId | Metrics: $count"
            )

          } finally {
            output.unpersist()
          }
        }
        .start()

      println("\n=== Elasticsearch Streaming Started ===")
      println(s"Source: $source")
      println(s"Dataset ID: $datasetId")
      println(s"Index: $index")
      println(s"Checkpoint: $checkpointBase")

      /* Monitor active streaming queries */

      if (availableNow) {
        metricsQuery.awaitTermination()
        invalidQuery.awaitTermination()
      } else {
        spark.streams.awaitAnyTermination()
      }

    } finally {

      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}