
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object CampaignIQStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CampaignIQ Structured Streaming")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val source = args.headOption
      .orElse(sys.env.get("STREAM_SOURCE"))
      .getOrElse("file")
      .toLowerCase

    val rawEvents = source match {

      case "file" =>
        val inputPath = sys.env.getOrElse(
          "STREAM_INPUT_PATH",
          "dataset/stream-input"
        )

        spark.readStream
          .format("text")
          .load(inputPath)
          .select(col("value").alias("raw_json"))

      case "kafka" =>
        val bootstrapServers = sys.env.getOrElse(
          "KAFKA_BOOTSTRAP_SERVERS",
          "localhost:9092"
        )

        val topic = sys.env.getOrElse(
          "KAFKA_TOPIC",
          "campaign_events"
        )

        spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", bootstrapServers)
          .option("subscribe", topic)
          .option("startingOffsets", "earliest")
          .load()
          .select(
            col("value").cast("string").alias("raw_json")
          )

      case other =>
        throw new IllegalArgumentException(
          s"Unsupported source: $other. Use file or kafka."
        )
    }

    val (validEvents, invalidEvents) =
      CampaignMetrics.parseAndValidate(rawEvents)

    val metrics =
      CampaignMetrics.aggregateMetrics(validEvents)

    val checkpointRoot = sys.env.getOrElse(
      "STREAM_CHECKPOINT_PATH",
      "checkpoints"
    )

    val outputRoot = sys.env.getOrElse(
      "STREAM_OUTPUT_PATH",
      "output/metrics"
    )

    val invalidQuery = invalidEvents
      .writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .option(
        "checkpointLocation",
        s"$checkpointRoot/$source-invalid"
      )
      .start()

    val metricsQuery = metrics
      .writeStream
      .format("parquet")
      .outputMode("append")
      .option("path", s"$outputRoot/$source")
      .option(
        "checkpointLocation",
        s"$checkpointRoot/$source-metrics"
      )
      .trigger(Trigger.ProcessingTime("10 seconds"))
      .start()

    println(s"CampaignIQ streaming started. Source: $source")
    println("Metrics are grouped into 5-minute event-time windows.")
    println(s"Finalized metrics are written as Parquet to $outputRoot/$source")

    try {
      metricsQuery.awaitTermination()
    } finally {
      invalidQuery.stop()
      spark.stop()
    }
  }
}
