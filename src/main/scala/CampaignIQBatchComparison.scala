import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object CampaignIQBatchComparison {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("CampaignIQ Batch Comparison")
      .master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val inputPath = args.headOption
      .getOrElse("dataset/campaign_events_demo.jsonl")

    println("======================================")
    println("CampaignIQ Batch Processing")
    println(s"Input: $inputPath")
    println("======================================")

    // Read the complete JSONL file as a batch DataFrame
    val rawEvents = spark.read
      .format("text")
      .load(inputPath)
      .select(col("value").alias("raw_json"))

    // Reuse the same parsing and validation logic as Streaming
    val (validEvents, invalidEvents) =
      CampaignMetrics.parseAndValidate(rawEvents)

    val totalCount = rawEvents.count()
    val validCount = validEvents.count()
    val invalidCount = invalidEvents.count()

    println(s"Total events: $totalCount")
    println(s"Valid events: $validCount")
    println(s"Invalid events: $invalidCount")

    // Batch aggregation using shared campaign metrics logic
    val metrics = CampaignMetrics
      .aggregateMetrics(validEvents, useWatermark = false)
      .orderBy("window_start", "campaign")
    println("\n========== BATCH METRICS ==========")

    metrics.show(30, truncate = false)

    println("\n========== BATCH SUMMARY ==========")
    println(s"Total input events: $totalCount")
    println(s"Valid events: $validCount")
    println(s"Invalid events: $invalidCount")
    println(s"Number of campaign windows: ${metrics.count()}")

    println("\nBatch processing completed successfully.")

    spark.stop()
  }
}
