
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

    try {
      val source = args.headOption
        .orElse(sys.env.get("STREAM_SOURCE"))
        .getOrElse("file")
        .toLowerCase

      val sink = sys.env.getOrElse("STREAM_SINK", if (source == "kafka") "mongo" else "parquet")
      require(Set("mongo", "parquet").contains(sink), "STREAM_SINK must be mongo or parquet")
      val namespace = sys.env.getOrElse("STREAM_DATASET_ID", "")
      require(sink != "mongo" || namespace.trim.nonEmpty, "Set a stable STREAM_DATASET_ID for the checkpoint")
      val trigger = if (sys.env.get("STREAM_AVAILABLE_NOW").contains("true")) Trigger.AvailableNow()
        else Trigger.ProcessingTime(sys.env.getOrElse("STREAM_TRIGGER", "10 seconds"))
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
            .option("maxOffsetsPerTrigger", sys.env.getOrElse("KAFKA_MAX_OFFSETS_PER_TRIGGER", "3000"))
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

      val metricsCheckpoint = s"$checkpointRoot/$source-$sink-metrics-v1"
      if (sink == "parquet") {
        val output = new org.apache.hadoop.fs.Path(s"$outputRoot/$source")
        val checkpoint = new org.apache.hadoop.fs.Path(metricsCheckpoint)
        require(!output.getFileSystem(spark.sparkContext.hadoopConfiguration)
          .exists(new org.apache.hadoop.fs.Path(output, "_spark_metadata")) ||
          checkpoint.getFileSystem(spark.sparkContext.hadoopConfiguration)
            .exists(new org.apache.hadoop.fs.Path(checkpoint, "metadata")),
          "Parquet output already exists without this pipeline checkpoint; choose fresh output and checkpoint paths")
      }

      val invalidQuery = invalidEvents
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option(
          "checkpointLocation",
          s"$checkpointRoot/$source-invalid"
        )
        .trigger(trigger)
        .start()

      val writer = metrics.writeStream
        .option("checkpointLocation", metricsCheckpoint)
        .trigger(trigger)
      val metricsQuery = if (sink == "mongo") {
        val config = MongoConfig()
        MongoStorage.initialize(config)
        val inputIdentity = if (source == "kafka")
          sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092") + "/" +
            sys.env.getOrElse("KAFKA_TOPIC", "campaign_events")
        else java.nio.file.Paths.get(sys.env.getOrElse("STREAM_INPUT_PATH", "dataset/stream-input")).toAbsolutePath.normalize.toString
        LivePipelineSink.claim(namespace, source + ":" + inputIdentity + ":" +
          java.nio.file.Paths.get(checkpointRoot).toAbsolutePath.normalize.toString + ":mongo-v1", config)
        writer.outputMode("update").foreachBatch { (batch: org.apache.spark.sql.DataFrame, id: Long) =>
          LivePipelineSink.write(batch, id, namespace, config)
        }.start()
      } else writer.format("parquet").outputMode("append")
        .option("path", s"$outputRoot/$source").start()

      println(s"CampaignIQ streaming started. Source: $source")
      println("Metrics are grouped into 5-minute event-time windows.")
      println(s"Metrics sink: $sink; dataset namespace: $namespace")

      if (sys.env.get("STREAM_AVAILABLE_NOW").contains("true")) {
        metricsQuery.awaitTermination()
        invalidQuery.awaitTermination()
        // Retain actual progress for bounded integration/recovery checks.
        sys.env.get("STREAM_PROGRESS_PATH").foreach { path =>
          java.nio.file.Files.writeString(java.nio.file.Paths.get(path),
            metricsQuery.recentProgress.map(_.json).mkString("[", ",", "]"))
        }
      } else spark.streams.awaitAnyTermination()
    } finally {
      spark.streams.active.foreach(_.stop())
      spark.stop()
    }
  }
}
