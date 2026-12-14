import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class CampaignMetricsSpec extends AnyFunSuite with BeforeAndAfterAll {
  private var spark: SparkSession = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark = SparkSession.builder()
      .appName("CampaignMetricsSpec")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
  }

  override protected def afterAll(): Unit = {
    if (spark != null) spark.stop()
    super.afterAll()
  }

  private def json(
    id: String,
    eventType: String,
    seconds: Long,
    uid: String,
    cost: String = "null",
    cpo: String = "null"
  ): String = {
    val eventTime = f"1970-01-01T00:${seconds / 60}%02d:${seconds % 60}%02dZ"
    s"""{"event_id":"$id","event_type":"$eventType","event_time_seconds":$seconds,"event_time":"$eventTime","uid":"$uid","campaign":"campaign","cost":$cost,"cpo":$cpo}"""
  }

  private def parse(records: Seq[String]): (DataFrame, DataFrame) = {
    val session = spark
    import session.implicits._
    CampaignMetrics.parseAndValidate(records.toDS().toDF("raw_json"))
  }

  test("rejects invalid numeric values and accepts zero and producer values") {
    val records = Seq(
      json("zero-cost", "impression", 1, "u0", cost = "0.0"),
      json("producer-cost", "impression", 2, "u1", cost = "1.0E-5"),
      json("negative-cost", "impression", 3, "u2", cost = "-1.0"),
      json("nan-cost", "impression", 4, "u3", cost = "NaN"),
      json("infinite-cost", "impression", 5, "u4", cost = "Infinity"),
      json("zero-cpo", "conversion", 6, "u5", cpo = "0.0"),
      json("producer-cpo", "conversion", 7, "u6", cpo = "0.2"),
      json("negative-cpo", "conversion", 8, "u7", cpo = "-1.0"),
      json("nan-cpo", "conversion", 9, "u8", cpo = "NaN"),
      json("infinite-cpo", "conversion", 10, "u9", cpo = "Infinity"),
      json("negative-seconds", "click", -1, "u10")
    )
    val (valid, invalid) = parse(records)

    assert(valid.count() == 4)
    assert(invalid.count() == 7)
    assert(invalid.select("event_id").collect().map(_.getString(0)).toSet == Set(
      "negative-cost", "nan-cost", "infinite-cost", "negative-cpo",
      "nan-cpo", "infinite-cpo", "negative-seconds"
    ))
  }

  test("preserves null rates and counts only impression users") {
    val records = Seq(
      json("conversion-only", "conversion", 60, "conversion-user", cpo = "0.2"),
      json("impression-only", "impression", 360, "impression-user", cost = "0.0"),
      json("audience-impression", "impression", 660, "impression-user-a", cost = "0.1"),
      json("audience-click", "click", 661, "click-user"),
      json("audience-conversion", "conversion", 662, "conversion-user-b", cpo = "0.2"),
      json("click-only", "click", 960, "click-only-user")
    )
    val (valid, _) = parse(records)
    val rows = CampaignMetrics.aggregateMetrics(valid, useWatermark = false)
      .collect().map(row => row.getTimestamp(row.fieldIndex("window_start")).getTime / 60000L -> row)
      .toMap

    val conversionOnly = rows(0L)
    assert(conversionOnly.getAs[java.lang.Double]("ctr") == null)
    assert(conversionOnly.getAs[java.lang.Double]("conversion_rate") == null)
    assert(conversionOnly.getAs[Long]("unique_impression_users") == 0L)

    val impressionOnly = rows(5L)
    assert(impressionOnly.getAs[Double]("ctr") == 0.0)
    assert(impressionOnly.getAs[java.lang.Double]("conversion_rate") == null)
    assert(impressionOnly.getAs[Long]("unique_impression_users") == 1L)

    val mixed = rows(10L)
    assert(mixed.getAs[Long]("unique_impression_users") == 1L)
    assert(mixed.getAs[Long]("clicks") == 1L)
    assert(mixed.getAs[Double]("conversion_rate") == 1.0)

    val clickOnly = rows(15L)
    assert(clickOnly.getAs[java.lang.Double]("ctr") == null)
    assert(clickOnly.getAs[Double]("conversion_rate") == 0.0)
  }

  test("rejects disagreement between timestamp and observation seconds") {
    val record = json("inconsistent-time", "impression", 1, "u", cost = "0.1")
      .replace("\"event_time_seconds\":1", "\"event_time_seconds\":2")
    val (valid, invalid) = parse(Seq(record))
    assert(valid.count() == 0)
    assert(invalid.count() == 1)
  }
}
