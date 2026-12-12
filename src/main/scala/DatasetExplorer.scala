

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType

object DatasetExplorer {

  def main(args: Array[String]): Unit = {

    /* Creating the Spark session */
    /* Getting Spark settings from environment variables */
    val sparkMaster =
      sys.env.getOrElse("SPARK_MASTER", "local[2]")

    val shufflePartitions =
      sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "400")

    val maxPartitionBytes =
      sys.env.getOrElse("SPARK_MAX_PARTITION_BYTES", "32m")

    /* Creating the Spark session */
    val spark = SparkSession.builder()
      .appName("CampaignIQ - Dataset Exploration")
      .master(sparkMaster)
      .config("spark.sql.shuffle.partitions", shufflePartitions)
      .config("spark.sql.files.maxPartitionBytes", maxPartitionBytes)
      .getOrCreate()

    /* Reducing unnecessary Spark logs */
    spark.sparkContext.setLogLevel("ERROR")

    println(
      s"Max JVM Heap: ${Runtime.getRuntime.maxMemory() / 1024 / 1024} MB"
    )

    try {

      /* Getting the dataset path from arguments or environment */
      val datasetPath = args.headOption
        .orElse(sys.env.get("CRITEO_DATASET_PATH"))
        .getOrElse("dataset/criteo_attribution_dataset.tsv")

      println(s"Dataset Path: $datasetPath")

      /* Loading the dataset using the predefined schema */
      val df = spark.read
        .option("header", "true")
        .option("sep", "\t")
        .schema(CriteoSchema.schema)
        .csv(datasetPath)

      println("Dataset loaded!")

      /* Showing the dataset properties */
      df.show(5, false)
      df.printSchema()

      /* Running the dataset analyses */
      val nonNullRowCount = analyzeMissingValues(df)

      analyzeSentinelRelationships(df)
      analyzeDuplicates(df, nonNullRowCount)
      analyzeConversions(df)
      analyzeTimestamps(df)
      analyzeStatistics(df)
      analyzeConsistency(df)

      println("===== Dataset Exploration Completed =====")

    } finally {

      /* Closing the Spark session */
      spark.stop()
    }
  }


  /* Dataset dimensions and missing values analysis */
  def analyzeMissingValues(df: DataFrame): Long = {

    println("===== Dataset Dimensions and Null Rows =====")

    val allNull = df.columns
      .map(c => col(c).isNull)
      .reduce(_ && _)

    val anyNull = df.columns
      .map(c => col(c).isNull)
      .reduce(_ || _)

    /* Calculating the row counts in one aggregation */
    val rowStats = df.agg(
      count(lit(1)).alias("total_rows"),
      count(when(allNull, 1)).alias("fully_null_rows"),
      count(when(anyNull, 1)).alias("rows_with_any_null")
    ).first()

    val totalRows = rowStats.getAs[Long]("total_rows")

    val fullyNullRows =
      rowStats.getAs[Long]("fully_null_rows")

    val rowsWithAnyNull =
      rowStats.getAs[Long]("rows_with_any_null")

    val partiallyNullRows =
      rowsWithAnyNull - fullyNullRows

    val nonNullRowCount =
      totalRows - fullyNullRows

    println(s"Total Rows: $totalRows")
    println(s"Total Columns: ${df.columns.length}")
    println(s"Fully Null Rows: $fullyNullRows")
    println(s"Rows With Any Null: $rowsWithAnyNull")
    println(s"Partially Null Rows: $partiallyNullRows")
    println(s"Non-Empty Rows: $nonNullRowCount")

    /* Checking null values in each column */
    println("===== Null Values Analysis =====")

    df.agg(
      count(when(col(df.columns.head).isNull, 1))
        .alias(df.columns.head),

      df.columns.tail.toSeq.map(c =>
        count(when(col(c).isNull, 1)).alias(c)
      ): _*
    ).show(false)

    /* Getting the string columns from the schema */
    val stringColumns = df.schema.fields
      .filter(_.dataType == StringType)
      .map(_.name)
      .toSeq

    /* Checking empty strings */
    println("===== Empty Strings Analysis =====")

    df.select(
      stringColumns.map(c =>
        count(when(trim(col(c)) === "", 1)).alias(c)
      ): _*
    ).show(false)

    /* Checking sentinel values in all columns */
    println("===== Sentinel Values Analysis (-1) =====")

    df.select(
      df.schema.fields.toSeq.map(field => {

        val c = col(field.name)

        val condition =
          if (field.dataType == StringType)
            trim(c) === "-1"
          else
            c === -1

        count(when(condition, 1)).alias(field.name)

      }): _*
    ).show(false)

    nonNullRowCount
  }


  /* Checking the relationships between sentinel values */
  def analyzeSentinelRelationships(df: DataFrame): Unit = {

    println("===== Conversion Sentinel Relationship =====")

    df.groupBy("conversion")
      .agg(
        count(lit(1)).alias("total_records"),

        count(when(col("conversion_timestamp") === -1, 1))
          .alias("missing_conversion_timestamp"),

        count(when(col("conversion_id") === "-1", 1))
          .alias("missing_conversion_id"),

        count(when(col("click_pos") === -1, 1))
          .alias("missing_click_pos"),

        count(when(col("click_nb") === -1, 1))
          .alias("missing_click_nb")
      )
      .orderBy("conversion")
      .show(false)

    /* Checking the available click history */
    println("===== Click History Relationship =====")

    df.groupBy("click")
      .agg(
        count(lit(1)).alias("total_records"),

        count(when(col("time_since_last_click") === -1, 1))
          .alias("sentinel_last_click"),

        count(when(col("time_since_last_click") >= 0, 1))
          .alias("available_last_click")
      )
      .orderBy("click")
      .show(false)
  }


  /* Exact duplicate rows analysis */
  def analyzeDuplicates(
                         df: DataFrame,
                         nonNullRowCount: Long
                       ): Unit = {

    println("===== Exact Duplicate Rows Analysis =====")

    /* Excluding the fully null records */
    val nonNullDf = df.filter(
      df.columns.map(c => col(c).isNotNull)
        .reduce(_ || _)
    )

    /* Counting distinct records using all columns */
    val distinctRowCount = nonNullDf.distinct().count()

    val duplicateRowCount =
      nonNullRowCount - distinctRowCount

    val duplicateRate =
      if (nonNullRowCount > 0)
        duplicateRowCount.toDouble / nonNullRowCount * 100
      else
        0.0

    println(s"Non-Null Rows: $nonNullRowCount")
    println(s"Distinct Rows: $distinctRowCount")
    println(s"Exact Duplicate Rows: $duplicateRowCount")

    println(f"Duplicate Rate: $duplicateRate%.6f%%")
  }


  /* Getting records with available conversion IDs */
  def getConversionRecords(df: DataFrame): DataFrame = {

    df.filter(
      col("conversion") === 1 &&
        col("conversion_id").isNotNull &&
        col("conversion_id") =!= "-1"
    )
  }


  /* Conversion IDs and their consistency analysis */
  def analyzeConversions(df: DataFrame): Unit = {

    println("===== Conversion IDs Analysis =====")

    val conversionDf = getConversionRecords(df)

    /* Grouping records by conversion ID */
    val conversionIdCounts = conversionDf
      .groupBy("conversion_id")
      .agg(
        count(lit(1)).alias("record_count"),

        countDistinct("uid").alias("user_count"),

        countDistinct("campaign").alias("campaign_count"),

        countDistinct("conversion_timestamp")
          .alias("timestamp_count")
      )

    /* Calculating repeated IDs and consistency together */
    conversionIdCounts.agg(

      sum("record_count")
        .alias("total_conversion_records"),

      count(lit(1))
        .alias("unique_conversion_ids"),

      count(when(col("record_count") > 1, 1))
        .alias("repeated_conversion_ids"),

      sum(col("record_count") - 1)
        .alias("excess_conversion_records"),

      max("record_count")
        .alias("max_records_per_conversion"),

      count(when(col("user_count") > 1, 1))
        .alias("ids_with_multiple_users"),

      count(when(col("campaign_count") > 1, 1))
        .alias("ids_with_multiple_campaigns"),

      count(when(col("timestamp_count") > 1, 1))
        .alias("ids_with_multiple_timestamps")

    ).show(false)

    /* Checking a possible composite conversion key */
    println("===== Composite Conversion Key Analysis =====")

    val compositeKeyCounts = conversionDf
      .groupBy(
        "conversion_id",
        "uid",
        "conversion_timestamp"
      )
      .agg(
        count(lit(1)).alias("record_count"),

        countDistinct("campaign")
          .alias("campaign_count")
      )

    compositeKeyCounts.agg(

      count(lit(1))
        .alias("unique_composite_keys"),

      count(when(col("record_count") > 1, 1))
        .alias("repeated_composite_keys"),

      sum(col("record_count") - 1)
        .alias("excess_records"),

      count(when(col("campaign_count") > 1, 1))
        .alias("keys_with_multiple_campaigns")

    ).show(false)
  }


  /* Timestamp range and conversion delay analysis */
  def analyzeTimestamps(df: DataFrame): Unit = {

    println("===== Timestamp Range Analysis =====")

    /* Excluding sentinel conversion timestamps */
    val validConversionTimestamp = when(
      col("conversion_timestamp") >= 0,
      col("conversion_timestamp")
    )

    df.agg(

      min("timestamp")
        .alias("min_timestamp"),

      max("timestamp")
        .alias("max_timestamp"),

      (max("timestamp") - min("timestamp"))
        .alias("timestamp_range"),

      round(
        (max("timestamp") - min("timestamp")) / 86400,
        2
      ).alias("timestamp_range_days"),

      min(validConversionTimestamp)
        .alias("min_conversion_timestamp"),

      max(validConversionTimestamp)
        .alias("max_conversion_timestamp"),

      count(when(col("timestamp") < 0, 1))
        .alias("negative_timestamps"),

      count(when(col("conversion_timestamp") < -1, 1))
        .alias("invalid_conversion_timestamps")

    ).show(false)

    /* Calculating the delay between impression and conversion */
    println("===== Conversion Delay Analysis =====")

    val delayDf = df.filter(
      col("conversion") === 1 &&
        col("conversion_timestamp") >= 0 &&
        col("timestamp") >= 0
    ).withColumn(
      "conversion_delay",
      col("conversion_timestamp") - col("timestamp")
    )

    delayDf.agg(

      min("conversion_delay").alias("min_delay"),

      max("conversion_delay").alias("max_delay"),

      round(avg("conversion_delay"), 2)
        .alias("avg_delay"),

      round(avg("conversion_delay") / 86400, 2)
        .alias("avg_delay_days"),

      count(when(col("conversion_delay") < 0, 1))
        .alias("negative_delays"),

      count(when(col("conversion_delay") > 2592000, 1))
        .alias("delays_over_30_days")

    ).show(false)
  }


  /* Numerical columns statistics */
  def analyzeStatistics(df: DataFrame): Unit = {

    val statistics = Seq(
      "count",
      "mean",
      "stddev",
      "min",
      "25%",
      "50%",
      "75%",
      "max"
    )

    /* Statistics including the original sentinel values */
    println("===== Raw Descriptive Statistics =====")

    df.select(
        "cost",
        "cpo",
        "click_pos",
        "click_nb",
        "time_since_last_click"
      ).summary(statistics: _*)
      .show(false)

    /* Ignoring sentinel values when calculating statistics */
    println("===== Valid Values Statistics =====")

    df.select(

        when(col("click_pos") >= 0, col("click_pos"))
          .alias("click_pos"),

        when(col("click_nb") >= 0, col("click_nb"))
          .alias("click_nb"),

        when(
          col("time_since_last_click") >= 0,
          col("time_since_last_click")
        ).alias("time_since_last_click")

      ).summary(statistics: _*)
      .show(false)
  }


  /* Checking the logical consistency of the dataset */
  def analyzeConsistency(df: DataFrame): Unit = {

    println("===== Data Consistency Analysis =====")

    df.agg(

      count(when(!col("conversion").isin(0, 1), 1))
        .alias("invalid_conversion"),

      count(when(!col("click").isin(0, 1), 1))
        .alias("invalid_click"),

      count(when(!col("attribution").isin(0, 1), 1))
        .alias("invalid_attribution"),

      count(when(col("cost") < 0, 1))
        .alias("negative_cost"),

      count(when(col("cpo") < 0, 1))
        .alias("negative_cpo"),

      count(when(
        col("attribution") === 1 &&
          col("conversion") === 0, 1
      )).alias("attribution_without_conversion"),

      count(when(
        col("conversion") === 1 &&
          (
            col("click_pos") < 0 ||
              col("click_nb") <= 0 ||
              col("click_pos") >= col("click_nb")
            ), 1
      )).alias("unexpected_click_position"),

      count(when(col("time_since_last_click") < -1, 1))
        .alias("invalid_click_history")

    ).show(false)
  }
}
