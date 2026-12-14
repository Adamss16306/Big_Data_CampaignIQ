import org.apache.spark.sql.types._

object CriteoSchema {

  val schema = StructType(Seq(
    StructField("timestamp", LongType, true),
    StructField("uid", StringType, true),
    StructField("campaign", StringType, true),
    StructField("conversion", IntegerType, true),
    StructField("conversion_timestamp", LongType, true),
    StructField("conversion_id", StringType, true),
    StructField("attribution", IntegerType, true),
    StructField("click", IntegerType, true),
    StructField("click_pos", IntegerType, true),
    StructField("click_nb", IntegerType, true),
    StructField("cost", DoubleType, true),
    StructField("cpo", DoubleType, true),
    StructField("time_since_last_click", LongType, true),
    StructField("cat1", StringType, true),
    StructField("cat2", StringType, true),
    StructField("cat3", StringType, true),
    StructField("cat4", StringType, true),
    StructField("cat5", StringType, true),
    StructField("cat6", StringType, true),
    StructField("cat7", StringType, true),
    StructField("cat8", StringType, true),
    StructField("cat9", StringType, true)
  ))
}