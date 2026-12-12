
import org.apache.spark.sql.types._

object CampaignEventSchema {

  val schema: StructType = StructType(Seq(
    StructField("event_id", StringType, nullable = true),
    StructField("event_type", StringType, nullable = true),
    StructField("event_time_seconds", LongType, nullable = true),
    StructField("event_time", TimestampType, nullable = true),
    StructField("time_source", StringType, nullable = true),
    StructField("uid", StringType, nullable = true),
    StructField("campaign", StringType, nullable = true),
    StructField("cost", DoubleType, nullable = true),
    StructField("cpo", DoubleType, nullable = true),
    StructField("conversion_id", StringType, nullable = true),
    StructField("attribution", IntegerType, nullable = true)
  ))
}
