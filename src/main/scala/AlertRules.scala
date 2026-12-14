import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

case class AlertConfig(minImpressions: Long = 50, minCtr: Double = .25,
    minClicks: Long = 20, minCvr: Double = .10, zeroConversionClicks: Long = 10,
    conversionGraceSeconds: Long = 604800) {
  require(minImpressions > 0 && minClicks > 0 && zeroConversionClicks > 0, "Minimum counts must be positive")
  require(minCtr.isFinite && minCtr >= 0 && minCtr <= 1 && minCvr.isFinite && minCvr >= 0 && minCvr <= 1,
    "Rate thresholds must be finite fractions in [0,1]")
  require(conversionGraceSeconds >= 0, "Conversion grace must be nonnegative")
}
object AlertConfig {
  def fromEnv(): AlertConfig = {
    def number(name: String, default: Long): Long = sys.env.get(name).map(_.toLong).getOrElse(default)
    def rate(name: String, default: Double): Double = sys.env.get(name).map(_.toDouble).getOrElse(default)
    AlertConfig(number("ALERT_MIN_IMPRESSIONS", 50), rate("ALERT_MIN_CTR", .25),
      number("ALERT_MIN_CLICKS", 20), rate("ALERT_MIN_CVR", .10),
      number("ALERT_ZERO_CONVERSION_CLICKS", 10), number("ALERT_CONVERSION_GRACE_SECONDS", 604800))
  }
}

object AlertRules {
  /** Campaign-level snapshots only. The explicit cutoff is dataset event time, never wall-clock time. */
  def evaluate(metrics: DataFrame, observedThroughSeconds: Long, config: AlertConfig = AlertConfig()): DataFrame = {
    require(!metrics.isStreaming, "Evaluate a completed batch/snapshot, not a streaming DataFrame")
    require(observedThroughSeconds >= 0, "Observation cutoff must be nonnegative")
    val identity = Seq("dataset_id", "source", "campaign")
    val counts = Seq("impressions", "clicks", "conversions")
    require((identity ++ counts ++ Seq("last_impression_seconds")).forall(metrics.columns.contains),
      "Require dataset_id, source, campaign, counts and last_impression_seconds")
    identity.foreach(c => require(metrics.schema(c).dataType == StringType, s"$c must be a string"))
    (counts :+ "last_impression_seconds").foreach(c =>
      require(Set[DataType](LongType, IntegerType).contains(metrics.schema(c).dataType), s"$c must be integral"))
    val invalid = identity.map(c => col(c).isNull || length(trim(col(c))) === 0).reduce(_ || _) ||
      counts.map(c => col(c).isNull || col(c) < 0).reduce(_ || _) ||
      (col("last_impression_seconds") < 0) ||
      (col("impressions") > 0 && col("last_impression_seconds").isNull)
    require(metrics.filter(invalid).limit(1).count() == 0, "Invalid campaign metrics")
    require(metrics.groupBy(identity.map(col): _*).count().filter(col("count") > 1).limit(1).count() == 0,
      "One complete campaign aggregate is required; do not pass per-window rows")
    val rated = CampaignAnalytics.withRates(metrics)
    val mature = coalesce(col("last_impression_seconds").isNotNull &&
      lit(observedThroughSeconds) - col("last_impression_seconds") >= config.conversionGraceSeconds, lit(false))
    def rule(name: String, eligible: Column, ready: Column, condition: Column,
        value: Column, minimum: Long, threshold: Double, explanation: String): DataFrame = rated
      .withColumn("rule", lit(name)).withColumn("conversion_mature", mature)
      .withColumn("status", when(!eligible, "insufficient_data").when(!ready, "pending")
        .when(coalesce(condition, lit(false)), "active").otherwise("clear"))
      .withColumn("active", col("status") === "active")
      .withColumn("observed_value", value.cast("double"))
      .withColumn("minimum_count", lit(minimum)).withColumn("threshold", lit(threshold))
      .withColumn("observed_through_seconds", lit(observedThroughSeconds))
      .withColumn("conversion_grace_seconds", lit(config.conversionGraceSeconds))
      .withColumn("explanation", lit(explanation))
    Seq(
      rule("low_ctr", col("impressions") >= config.minImpressions, lit(true), col("ctr") < config.minCtr,
        col("ctr"), config.minImpressions, config.minCtr, "Review creative and targeting; low CTR alone does not establish the cause."),
      rule("low_observed_cvr", col("clicks") >= config.minClicks, mature, col("observed_cvr_proxy") < config.minCvr,
        col("observed_cvr_proxy"), config.minClicks, config.minCvr, "Review tracking, landing page and traffic quality after allowing conversion delay; this is an event ratio, not cohort attribution."),
      rule("clicks_without_conversions", col("clicks") >= config.zeroConversionClicks, mature, col("conversions") === 0,
        col("conversions"), config.zeroConversionClicks, 0.0, "Clicks have no observed conversions after the configured grace; verify tracking and conversion completeness.")
    ).reduce(_.unionByName(_))
  }
}
