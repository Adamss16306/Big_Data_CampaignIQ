/* Spark libraries */
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/* File management libraries */
import java.nio.file.{Files, Paths, StandardCopyOption}

object DatasetSampler {

  def main(args: Array[String]): Unit = {

    /* Getting Spark settings from environment variables */
    val sparkMaster = sys.env.getOrElse("SPARK_MASTER", "local[2]")
    val shufflePartitions = sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "400")
    val maxPartitionBytes = sys.env.getOrElse("SPARK_MAX_PARTITION_BYTES", "32m")

    /* Creating the Spark session */
    val spark = SparkSession.builder()
      .appName("CampaignIQ - Dataset Sampling")
      .master(sparkMaster)
      .config("spark.sql.shuffle.partitions", shufflePartitions)
      .config("spark.sql.files.maxPartitionBytes", maxPartitionBytes)
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      /* Getting the dataset path */
      val datasetPath = args.headOption
        .orElse(sys.env.get("CRITEO_DATASET_PATH"))
        .getOrElse("dataset/criteo_attribution_dataset.tsv")

      /* Defining configurable sample settings */
      val sampleSize = sys.env
        .getOrElse("CRITEO_SAMPLE_SIZE", "10000")
        .toInt

      require(sampleSize > 0, "Sample size must be positive")

      val outputPath = Paths.get(
        sys.env.getOrElse(
          "CRITEO_SAMPLE_OUTPUT_PATH",
          "dataset/criteo_sample.tsv"
        )
      )

      val tempPath = outputPath.resolveSibling(
        outputPath.getFileName.toString + "_temp"
      )

      println(s"Dataset Path: $datasetPath")
      println(s"Requested Sample Size: $sampleSize")

      /* Loading the original dataset */
      val rawDf = spark.read
        .option("header", "true")
        .option("sep", "\t")
        .schema(CriteoSchema.schema)
        .csv(datasetPath)

      println("Dataset loaded!")

      /* Reusing the A02 cleaning logic */
      val cleanDf = DatasetCleaner.cleanDataset(rawDf)

      /* Selecting a deterministic sample using all columns */
      val sampleDf = cleanDf
        .withColumn(
          "sample_hash",
          xxhash64(cleanDf.columns.map(col): _*)
        )
        .orderBy(
          (Seq(col("sample_hash")) ++
            cleanDf.columns.map(col)): _*
        )
        .limit(sampleSize)
        .drop("sample_hash")
        .cache()

      try {

        /* Verifying the sample size */
        val actualSampleSize = sampleDf.count()

        require(
          actualSampleSize == sampleSize,
          s"Expected $sampleSize records but found $actualSampleSize"
        )

        /* Validating the sampled records */
        println("===== Sample Validation =====")

        DatasetCleaner.validateDataset(sampleDf)

        val invalidRecords = sampleDf
          .filter(!DatasetCleaner.isValidRecord(sampleDf))
          .count()

        require(invalidRecords == 0, "Sample contains invalid records")

        /* Calculating sample statistics */
        println("===== Sample Statistics =====")

        sampleDf.agg(
          count(lit(1)).alias("total_records"),
          countDistinct("uid").alias("unique_users"),
          countDistinct("campaign").alias("unique_campaigns"),
          sum("click").alias("clicked_records"),
          sum("conversion").alias("conversion_records"),
          sum("attribution").alias("attributed_records"),
          min("timestamp").alias("min_timestamp"),
          max("timestamp").alias("max_timestamp")
        ).show(false)

        /* Showing the sample preview */
        println("===== Sample Preview =====")

        sampleDf
          .orderBy("timestamp")
          .show(5, false)

        /* Creating the output directory */
        Files.createDirectories(outputPath.getParent)

        /* Writing the sample as a single TSV partition */
        sampleDf
          .coalesce(1)
          .sortWithinPartitions(
            (Seq(col("timestamp")) ++
              sampleDf.columns
                .filterNot(_ == "timestamp")
                .map(col)): _*
          )
          .write
          .mode("overwrite")
          .option("header", "true")
          .option("sep", "\t")
          .csv(tempPath.toString)

        /* Locating the generated Spark part file */
        val files = Files.list(tempPath)

        val partFile = try {
          files
            .filter(path =>
              path.getFileName.toString.startsWith("part-") &&
                path.getFileName.toString.endsWith(".csv")
            )
            .findFirst()
            .orElseThrow(() =>
              new IllegalStateException("Sample part file not found")
            )
        } finally {
          files.close()
        }

        /* Moving the part file to the final TSV path */
        Files.move(
          partFile,
          outputPath,
          StandardCopyOption.REPLACE_EXISTING
        )

        /* Removing temporary Spark output files */
        val tempFiles = Files.list(tempPath)

        try {
          tempFiles.forEach(path => Files.deleteIfExists(path))
        } finally {
          tempFiles.close()
        }

        Files.deleteIfExists(tempPath)

        /* Verifying the saved sample */
        val savedDf = spark.read
          .option("header", "true")
          .option("sep", "\t")
          .schema(CriteoSchema.schema)
          .csv(outputPath.toString)

        val savedRecords = savedDf.count()

        require(
          savedRecords == sampleSize,
          "Saved sample size does not match the requested size"
        )

        println("===== Sample Export Results =====")
        println(s"Saved Records: $savedRecords")
        println(s"Saved Columns: ${savedDf.columns.length}")
        println(s"Output File: ${outputPath.toAbsolutePath}")
        println(s"File Size: ${Files.size(outputPath)} bytes")

        println("===== Dataset Sampling Completed =====")

      } finally {

        /* Releasing the cached sample */
        sampleDf.unpersist()

      }

    } finally {

      /* Closing the Spark session */
      spark.stop()

    }

  }

}