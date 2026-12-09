import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

case class AlertConfig(minImpressions: Long = 50, minCtr: Double = 0.25,
    minClicks: Long = 20, minCvr: Double = 0.10, zeroConversionClicks: Long = 10,
    conversionGraceSeconds: Long = 604800) {
  require(minImpressions > 0 && minClicks > 0 && zeroConversionClicks > 0)
  require(minCtr >= 0 && minCtr <= 1 && minCvr >= 0 && minCvr <= 1)
  require(conversionGraceSeconds >= 0)
}
object AlertConfig {
  def fromEnv(): AlertConfig = {
    def long(k: String, d: Long): Long = sys.env.get(k).map(_.toLong).getOrElse(d)
    def double(k: String, d: Double): Double = sys.env.get(k).map(_.toDouble).getOrElse(d)
    AlertConfig(long("ALERT_MIN_IMPRESSIONS", 50), double("ALERT_MIN_CTR", .25),
      long("ALERT_MIN_CLICKS", 20), double("ALERT_MIN_CVR", .10),
      long("ALERT_ZERO_CONVERSION_CLICKS", 10), long("ALERT_CONVERSION_GRACE_SECONDS", 604800))
  }
}
object AlertRules {
  /** Emit active AND inactive evaluations so replacement upserts clear obsolete alerts. */
  def evaluate(metrics: DataFrame, observedThroughSeconds: Long, c: AlertConfig): DataFrame = {
    val mature = col("last_impression_seconds").isNotNull &&
      lit(observedThroughSeconds) - col("last_impression_seconds") >= c.conversionGraceSeconds
    val rules = Seq(
      ("low_ctr", col("impressions") >= c.minImpressions && col("ctr") < c.minCtr),
      ("low_observed_cvr", mature && col("clicks") >= c.minClicks && col("observed_cvr_proxy") < c.minCvr),
      ("clicks_without_conversions", mature && col("clicks") >= c.zeroConversionClicks && col("conversions") === 0))
    rules.map { case (rule, active) => metrics
      .withColumn("rule", lit(rule)).withColumn("active", coalesce(active, lit(false)))
      .withColumn("conversion_mature", mature)
      .withColumn("observed_through_seconds", lit(observedThroughSeconds))
      .withColumn("conversion_grace_seconds", lit(c.conversionGraceSeconds))
      .withColumn("min_impressions", lit(c.minImpressions)).withColumn("min_ctr", lit(c.minCtr))
      .withColumn("min_clicks", lit(c.minClicks)).withColumn("min_cvr", lit(c.minCvr))
      .withColumn("zero_conversion_clicks", lit(c.zeroConversionClicks))
    }.reduce(_.unionByName(_))
  }
}
