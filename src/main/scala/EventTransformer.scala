/* Spark libraries */
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/* File management libraries */
import java.nio.file.{Files, Paths, StandardCopyOption}

object EventTransformer {

  def main(args: Array[String]): Unit = {

    /* Getting Spark settings */
    val sparkMaster =
      sys.env.getOrElse("SPARK_MASTER", "local[2]")

    val shufflePartitions =
      sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "400")

    val maxPartitionBytes =
      sys.env.getOrElse("SPARK_MAX_PARTITION_BYTES", "32m")

    /* Creating the Spark session */
    val spark = SparkSession.builder()
      .appName("CampaignIQ - Event Transformation")
      .master(sparkMaster)
      .config("spark.sql.shuffle.partitions", shufflePartitions)
      .config("spark.sql.files.maxPartitionBytes", maxPartitionBytes)
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      /* Getting input and output paths */
      val inputPath = args.headOption
        .orElse(sys.env.get("CRITEO_EVENT_INPUT_PATH"))
        .getOrElse("dataset/criteo_demo.tsv")

      /* Defining configurable output paths */
      val outputPath = Paths.get(
        sys.env.getOrElse(
          "CRITEO_EVENT_OUTPUT_PATH",
          "dataset/campaign_events_demo.jsonl"
        )
      )

      val tempPath = outputPath.resolveSibling(
        outputPath.getFileName.toString + "_temp"
      )

      println(s"Input Dataset: $inputPath")

      /* Loading and cleaning the input records */
      val rawDf = spark.read
        .option("header", "true")
        .option("sep", "\t")
        .schema(CriteoSchema.schema)
        .csv(inputPath)

      val cleanDf = DatasetCleaner
        .cleanDataset(rawDf)
        .cache()

      try {

        val inputRecords = cleanDf.count()

        println(s"Clean Input Records: $inputRecords")

        require(inputRecords > 0, "Input dataset is empty")

        /* Creating the three event types */
        val impressions = createImpressionEvents(cleanDf)
        val clicks = createClickEvents(cleanDf)
        val conversions = createConversionEvents(cleanDf)

        /* Combining all events */
        val events = impressions
          .unionByName(clicks)
          .unionByName(conversions)
          .cache()

        try {

          /* Calculating event statistics */
          println("===== Event Statistics =====")

          events.groupBy("event_type")
            .count()
            .orderBy("event_type")
            .show(false)

          val totalEvents = events.count()

          val expectedImpressions = inputRecords

          val expectedClicks = cleanDf
            .filter(col("click") === 1)
            .count()

          val expectedConversions = cleanDf
            .filter(col("conversion") === 1)
            .select(
              "conversion_id",
              "uid",
              "conversion_timestamp"
            )
            .distinct()
            .count()

          /* Validating event counts */
          require(
            impressions.count() == expectedImpressions,
            "Incorrect impression count"
          )

          require(
            clicks.count() == expectedClicks,
            "Incorrect click count"
          )

          require(
            conversions.count() == expectedConversions,
            "Incorrect conversion count"
          )

          require(
            totalEvents ==
              expectedImpressions +
                expectedClicks +
                expectedConversions,
            "Incorrect total event count"
          )

          /* Checking event timestamps */
          val invalidEvents = events.filter(
            col("event_time").isNull ||
              col("event_time_seconds").isNull ||
              col("event_time_seconds") < 0 ||
              col("uid").isNull ||
              col("campaign").isNull
          ).count()

          require(
            invalidEvents == 0,
            "Invalid events detected"
          )

          /* Displaying validation results */
          println("===== Event Validation =====")
          println(s"Input Records: $inputRecords")
          println(s"Impression Events: $expectedImpressions")
          println(s"Click Events: $expectedClicks")
          println(s"Conversion Events: $expectedConversions")
          println(s"Total Events: $totalEvents")
          println(s"Invalid Events: $invalidEvents")

          println("===== Event Time Range =====")

          events.agg(
            min("event_time").alias("first_event"),
            max("event_time").alias("last_event")
          ).show(false)

          /* Showing event examples */
          println("===== Event Preview =====")

          events.orderBy("event_time_seconds")
            .show(10, false)

          /* Exporting events in chronological order */
          Files.createDirectories(outputPath.getParent)

          events.coalesce(1)
            .sortWithinPartitions(
              col("event_time_seconds"),
              col("event_order"),
              col("event_id")
            )
            .drop("event_order")
            .write
            .mode("overwrite")
            .option("ignoreNullFields", "false")
            .option(
              "timestampFormat",
              "yyyy-MM-dd'T'HH:mm:ssXXX"
            )
            .json(tempPath.toString)

          /* Locating the generated JSON part file */
          val files = Files.list(tempPath)

          val partFile = try {

            files.filter(path =>
                path.getFileName.toString.startsWith("part-") &&
                  path.getFileName.toString.endsWith(".json")
              ).findFirst()
              .orElseThrow(() =>
                new IllegalStateException(
                  "JSON part file not found"
                )
              )

          } finally {
            files.close()
          }

          /* Moving the JSON file to its final path */
          Files.move(
            partFile,
            outputPath,
            StandardCopyOption.REPLACE_EXISTING
          )

          /* Removing temporary Spark output files */
          val tempFiles = Files.list(tempPath)

          try {
            tempFiles.forEach(path =>
              Files.deleteIfExists(path)
            )
          } finally {
            tempFiles.close()
          }

          Files.deleteIfExists(tempPath)

          /* Verifying the exported JSON events */
          val savedEvents = spark.read
            .schema(events.drop("event_order").schema)
            .json(outputPath.toString)

          val savedCount = savedEvents.count()

          require(
            savedCount == totalEvents,
            "Exported event count does not match"
          )

          println("===== Event Export Results =====")
          println(s"Saved Events: $savedCount")
          println(s"Output File: ${outputPath.toAbsolutePath}")
          println(s"File Size: ${Files.size(outputPath)} bytes")

          println("===== Event Transformation Completed =====")

        } finally {
          events.unpersist()
        }

      } finally {
        cleanDf.unpersist()
      }

    } finally {
      spark.stop()
    }
  }

  /* Creating a stable fingerprint for each source record */
  def withRecordId(df: DataFrame): DataFrame = {

    val recordHash = sha2(
      to_json(struct(df.columns.map(col): _*)),
      256
    )

    val hashedDf = df.withColumn("record_hash", recordHash)

    val duplicateWindow = Window
      .partitionBy("record_hash")
      .orderBy(col("record_hash"))

    hashedDf
      .withColumn(
        "record_number",
        row_number().over(duplicateWindow)
      )
      .withColumn(
        "record_id",
        concat_ws(
          "-",
          col("record_hash"),
          col("record_number")
        )
      )
  }

  /* Creating one impression event per record */
  def createImpressionEvents(df: DataFrame): DataFrame = {

    val records = withRecordId(df)

    records.select(
      concat(lit("imp-"), col("record_id"))
        .alias("event_id"),

      lit("impression").alias("event_type"),

      col("timestamp").alias("event_time_seconds"),

      timestamp_seconds(col("timestamp"))
        .alias("event_time"),

      lit("recorded_impression_time")
        .alias("time_source"),

      col("uid"),
      col("campaign"),
      col("cost"),

      lit(null).cast("double").alias("cpo"),
      lit(null).cast("string").alias("conversion_id"),
      lit(null).cast("int").alias("attribution"),

      lit(0).alias("event_order")
    )
  }

  /* Creating click events using impression time as a proxy */
  def createClickEvents(df: DataFrame): DataFrame = {

    val records = withRecordId(df)

    records
      .filter(col("click") === 1)
      .select(
        concat(lit("clk-"), col("record_id"))
          .alias("event_id"),

        lit("click").alias("event_type"),

        col("timestamp").alias("event_time_seconds"),

        timestamp_seconds(col("timestamp"))
          .alias("event_time"),

        lit("impression_time_proxy")
          .alias("time_source"),

        col("uid"),
        col("campaign"),

        lit(null).cast("double").alias("cost"),
        lit(null).cast("double").alias("cpo"),
        lit(null).cast("string").alias("conversion_id"),
        lit(null).cast("int").alias("attribution"),

        lit(1).alias("event_order")
      )
  }

  /* Creating one conversion event per composite key */
  def createConversionEvents(df: DataFrame): DataFrame = {

    val conversionRecords = df
      .filter(col("conversion") === 1)

    /* Preferring attributed records when available */
    val conversionWindow = Window
      .partitionBy(
        "conversion_id",
        "uid",
        "conversion_timestamp"
      )
      .orderBy(
        col("attribution").desc,
        col("timestamp").desc,
        col("campaign").asc,
        col("cpo").asc
      )

    val uniqueConversions = conversionRecords
      .withColumn(
        "conversion_rank",
        row_number().over(conversionWindow)
      )
      .filter(col("conversion_rank") === 1)

    uniqueConversions.select(
      concat(
        lit("conv-"),
        sha2(
          to_json(
            struct(
              col("conversion_id"),
              col("uid"),
              col("conversion_timestamp")
            )
          ),
          256
        )
      ).alias("event_id"),

      lit("conversion").alias("event_type"),

      col("conversion_timestamp")
        .alias("event_time_seconds"),

      timestamp_seconds(col("conversion_timestamp"))
        .alias("event_time"),

      lit("recorded_conversion_time")
        .alias("time_source"),

      col("uid"),
      col("campaign"),

      lit(null).cast("double").alias("cost"),

      col("cpo"),
      col("conversion_id"),
      col("attribution"),

      lit(2).alias("event_order")
    )
  }
}