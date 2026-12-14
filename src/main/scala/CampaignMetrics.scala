
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object CampaignMetrics {

  def parseAndValidate(rawEvents: DataFrame): (DataFrame, DataFrame) = {

    def finiteNonNegative(value: org.apache.spark.sql.Column) =
      value.isNotNull && value >= 0 && !isnan(value) &&
        value =!= lit(Double.PositiveInfinity)

    val parsed = rawEvents
      .select(
        col("raw_json"),
        from_json(
          col("raw_json"),
          CampaignEventSchema.schema
        ).alias("event")
      )
      .select(
        col("raw_json"),
        col("event.*")
      )

    val validCondition =
      col("event_id").isNotNull &&
        (length(trim(col("event_id"))) > 0) &&
        col("event_type").isin("impression", "click", "conversion") &&
        col("event_time").isNotNull &&
        col("event_time_seconds").isNotNull &&
        (col("event_time_seconds") >= 0) &&
        (unix_seconds(col("event_time")) === col("event_time_seconds")) &&
        col("uid").isNotNull &&
        (length(trim(col("uid"))) > 0) &&
        col("campaign").isNotNull &&
        (length(trim(col("campaign"))) > 0) &&
        (
          (col("event_type") === "impression" && finiteNonNegative(col("cost"))) ||
            (col("event_type") === "click") ||
            (col("event_type") === "conversion" && finiteNonNegative(col("cpo")))
          )

    val isValid = coalesce(validCondition, lit(false))

    val validEvents = parsed
      .filter(isValid)
      .drop("raw_json")

    val invalidEvents = parsed
      .filter(not(isValid))

    (validEvents, invalidEvents)
  }

  def aggregateMetrics(
                        events: DataFrame,
                        useWatermark: Boolean = true
                      ): DataFrame = {

    val windowed =
      if (useWatermark) {
        events.withWatermark("event_time", "10 minutes")
      } else {
        events
      }
    val aggregated = windowed
      .groupBy(
        window(col("event_time"), "5 minutes"),
        col("campaign")
      )
      .agg(
        max(col("event_time_seconds")).alias("observed_through_seconds"),
        max(when(col("event_type") === "impression", col("event_time_seconds"))).alias("last_impression_seconds"),
        sum(
          when(col("event_type") === "impression", 1L)
            .otherwise(0L)
        ).alias("impressions"),

        sum(
          when(col("event_type") === "click", 1L)
            .otherwise(0L)
        ).alias("clicks"),

        sum(
          when(col("event_type") === "conversion", 1L)
            .otherwise(0L)
        ).alias("conversions"),

        sum(
          when(col("event_type") === "impression", col("cost"))
            .otherwise(0.0)
        ).alias("total_cost"),

        sum(
          when(col("event_type") === "conversion", col("cpo"))
            .otherwise(0.0)
        ).alias("total_cpo"),

        approx_count_distinct(
          when(col("event_type") === "impression", col("uid")),
          0.05
        ).alias("unique_impression_users")
      )

    aggregated
      .withColumn(
        "ctr",
        when(
          col("impressions") > 0,
          col("clicks").cast("double") / col("impressions")
        ).otherwise(lit(null).cast("double"))
      )
      .withColumn(
        "conversion_rate",
        when(
          col("clicks") > 0,
          col("conversions").cast("double") / col("clicks")
        ).otherwise(lit(null).cast("double"))
      )
      .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("campaign"),
        col("observed_through_seconds"),
        col("last_impression_seconds"),
        col("impressions"),
        col("clicks"),
        col("conversions"),
        col("total_cost"),
        col("total_cpo"),
        col("unique_impression_users"),
        col("ctr"),
        col("conversion_rate")
      )
  }
}
