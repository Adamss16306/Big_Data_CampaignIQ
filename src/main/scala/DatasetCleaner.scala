/* Spark libraries */
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object DatasetCleaner {

  def main(args: Array[String]): Unit = {

    /* Getting Spark settings from environment variables */
    val sparkMaster =
      sys.env.getOrElse("SPARK_MASTER", "local[2]")

    val shufflePartitions =
      sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "400")

    val maxPartitionBytes =
      sys.env.getOrElse("SPARK_MAX_PARTITION_BYTES", "32m")

    /* Creating the Spark session */
    val spark = SparkSession.builder()
      .appName("CampaignIQ - Dataset Cleaning")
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

      println(s"Dataset Path: $datasetPath")

      /* Loading the original dataset */
      val rawDf = spark.read
        .option("header", "true")
        .option("sep", "\t")
        .schema(CriteoSchema.schema)
        .csv(datasetPath)

      println("Dataset loaded!")

      /* Checking the dataset before cleaning */
      val totalRows = validateDataset(rawDf)

      /* Applying the cleaning rules */
      val cleanDf = cleanDataset(rawDf)

      /* Checking the dataset after cleaning */
      val cleanRows = cleanDf.count()

      println("===== Cleaning Results =====")

      println(s"Original Records: $totalRows")
      println(s"Clean Records: $cleanRows")
      println(s"Removed Records: ${totalRows - cleanRows}")

      val retentionRate =
        if (totalRows > 0)
          cleanRows.toDouble / totalRows * 100
        else
          0.0

      println(f"Data Retention Rate: $retentionRate%.6f%%")

      /* Validating the cleaned dataset */
      println("===== Post-Cleaning Validation =====")

      validateDataset(cleanDf)

      /* Showing a preview of the cleaned records */
      println("===== Clean Dataset Preview =====")

      cleanDf.show(5, false)

      println("===== Dataset Cleaning Completed =====")

    } finally {

      /* Closing the Spark session */
      spark.stop()
    }
  }


  /* Checking if the whole record is null */
  def isFullyNull(df: DataFrame): Column = {

    df.columns
      .map(c => col(c).isNull)
      .reduce(_ && _)
  }


  /* Checking if any column contains a null value */
  def hasNullValues(df: DataFrame): Column = {

    df.columns
      .map(c => col(c).isNull)
      .reduce(_ || _)
  }


  /* Checking invalid binary values */
  def hasInvalidBinaryValues: Column = {

    !col("conversion").isin(0, 1) ||
      !col("click").isin(0, 1) ||
      !col("attribution").isin(0, 1)
  }


  /* Checking invalid cost values */
  def hasInvalidCosts: Column = {

    col("cost") < 0 ||
      col("cpo") < 0 ||
      isnan(col("cost")) ||
      isnan(col("cpo")) ||
      abs(col("cost")) === Double.PositiveInfinity ||
      abs(col("cpo")) === Double.PositiveInfinity
  }


  /* Checking invalid timestamps */
  def hasInvalidTimestamps: Column = {

    col("timestamp") < 0 ||
      col("conversion_timestamp") < -1 ||
      (
        col("conversion") === 1 &&
          (
            col("conversion_timestamp") < col("timestamp") ||
              col("conversion_timestamp") - col("timestamp") > 2592000
            )
        )
  }


  /* Checking conversion and sentinel consistency */
  def hasInvalidConversion: Column = {

    (
      col("conversion") === 0 &&
        (
          col("conversion_timestamp") =!= -1 ||
            col("conversion_id") =!= "-1" ||
            col("click_pos") =!= -1 ||
            col("click_nb") =!= -1 ||
            col("attribution") =!= 0
          )
      ) ||
      (
        col("conversion") === 1 &&
          (
            col("conversion_timestamp") < 0 ||
              col("conversion_id") === "-1"
            )
        )
  }


  /* Checking invalid click positions */
  def hasInvalidClickPosition: Column = {

    col("conversion") === 1 &&
      (
        col("click_pos") < 0 ||
          col("click_nb") <= 0 ||
          col("click_pos") >= col("click_nb")
        )
  }


  /* Checking invalid click history */
  def hasInvalidClickHistory: Column = {

    col("time_since_last_click") < -1
  }


  /* Combining all data validation rules */
  def isValidRecord(df: DataFrame): Column = {

    !hasNullValues(df) &&
      !hasInvalidBinaryValues &&
      !hasInvalidCosts &&
      !hasInvalidTimestamps &&
      !hasInvalidConversion &&
      !hasInvalidClickPosition &&
      !hasInvalidClickHistory
  }


  /* Cleaning the dataset without modifying the original file */
  def cleanDataset(df: DataFrame): DataFrame = {

    /*
     * Preserving meaningful sentinel values,
     * repeated conversion IDs and exact duplicate records.
     */

    df.filter(isValidRecord(df))
  }


  /* Validating the dataset and printing quality statistics */
  def validateDataset(df: DataFrame): Long = {

    println("===== Dataset Validation =====")

    val validationStats = df.agg(

      count(lit(1))
        .alias("total_records"),

      count(when(isFullyNull(df), 1))
        .alias("fully_null_records"),

      count(when(
        hasNullValues(df) && !isFullyNull(df), 1
      )).alias("partially_null_records"),

      count(when(hasInvalidBinaryValues, 1))
        .alias("invalid_binary_values"),

      count(when(hasInvalidCosts, 1))
        .alias("invalid_costs"),

      count(when(hasInvalidTimestamps, 1))
        .alias("invalid_timestamps"),

      count(when(hasInvalidConversion, 1))
        .alias("invalid_conversions"),

      count(when(hasInvalidClickPosition, 1))
        .alias("invalid_click_positions"),

      count(when(hasInvalidClickHistory, 1))
        .alias("invalid_click_history"),

      count(when(isValidRecord(df), 1))
        .alias("valid_records"),

      count(when(
        !coalesce(isValidRecord(df), lit(false)), 1
      )).alias("invalid_records")

    ).first()

    /* Printing each validation result */
    validationStats.schema.fieldNames.foreach(name => {

      println(s"$name: ${validationStats.getAs[Long](name)}")

    })

    validationStats.getAs[Long]("total_records")
  }
}
