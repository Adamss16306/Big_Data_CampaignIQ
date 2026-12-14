import org.apache.spark.sql.functions._
import com.mongodb.client.MongoClients
import org.bson.Document
import java.util.UUID

object AlertChecks {
  def main(args: Array[String]): Unit = {
    require(sys.env.get("TEST_MONGO").contains("true") && sys.env.get("MONGO_DATABASE").exists(_.contains("test")))
    val spark = CampaignAnalytics.session("CampaignIQ C08 Real-data Checks")
    val config = MongoConfig(); val client = MongoClients.create(config.uri)
    val ns = "c08-" + UUID.randomUUID().toString
    try {
      MongoStorage.initialize(config)
      val events = CampaignAnalytics.readEvents(spark, "dataset/campaign_events.jsonl")
      val cutoff = events.agg(max("event_time_seconds")).first().getLong(0)
      val metrics = CampaignAnalytics.historical(events).withColumn("dataset_id", lit(ns))
        .withColumn("source", lit("historical")).cache()
      val defaults = AlertRules.evaluate(metrics, cutoff).cache()
      assert(defaults.count() == metrics.count() * 3)
      val allPending = AlertRules.evaluate(metrics, cutoff, AlertConfig(conversionGraceSeconds = Long.MaxValue))
      assert(allPending.filter(col("rule") =!= "low_ctr" && col("active")).count() == 0)
      assert(allPending.filter(col("status") === "pending").count() > 0)
      val sample = metrics.filter(col("impressions") >= 50 && col("ctr") > 0 && col("ctr") < 1).first()
      val boundaryCtr = sample.getAs[Double]("ctr")
      val exactBoundary = AlertRules.evaluate(metrics.filter(col("campaign") === sample.getAs[String]("campaign")), cutoff,
        AlertConfig(minImpressions = sample.getAs[Long]("impressions"), minCtr = boundaryCtr))
      assert(exactBoundary.filter(col("rule") === "low_ctr").first().getAs[String]("status") == "clear")
      val zeroClickCampaigns = defaults.filter(col("clicks") === 0 && col("rule") =!= "low_ctr")
      assert(zeroClickCampaigns.count() > 0 && zeroClickCampaigns.filter(col("active")).count() == 0)
      println("PASS real-data threshold boundaries, minimum-count eligibility, null rates and delayed-conversion pending states")
      val collection = client.getDatabase(config.database).getCollection("alerts")
      AlertStorage.write(defaults, config); AlertStorage.write(defaults, config)
      assert(collection.countDocuments(new Document("dataset_id", ns)) == defaults.count())
      val clearConfig = AlertConfig(minCtr = 0, minCvr = 0, zeroConversionClicks = Long.MaxValue)
      val cleared = AlertRules.evaluate(metrics, cutoff + 1, clearConfig)
      AlertStorage.write(cleared, config)
      assert(collection.countDocuments(new Document("dataset_id", ns).append("active", true)) == 0)
      AlertStorage.write(defaults, config) // earlier cutoff must not resurrect cleared alerts
      assert(collection.countDocuments(new Document("dataset_id", ns).append("active", true)) == 0)
      val stored = collection.find(new Document("dataset_id", ns)).iterator()
      try { while(stored.hasNext) assert(stored.next().get("observed_through_seconds").asInstanceOf[Number].longValue() == cutoff + 1) }
      finally stored.close()
      println("PASS MongoDB retry idempotence, active-to-clear replacement and stale-cutoff rejection")
      val streamNs = ns + "-stream"
      SparkMongoSink.writeBatch(CampaignAnalytics.windows(events), 0, streamNs, "exact", config)
      val campaignSnapshot = AlertStorage.streamingCampaigns(spark, streamNs, config).cache()
      val compared = campaignSnapshot.as("stored").join(metrics.as("batch"), Seq("campaign"))
      assert(compared.filter(col("stored.impressions") =!= col("batch.impressions") ||
        col("stored.clicks") =!= col("batch.clicks") || col("stored.conversions") =!= col("batch.conversions")).count() == 0)
      val streamAlerts = AlertRules.evaluate(campaignSnapshot, cutoff)
      AlertStorage.write(streamAlerts, config)
      assert(collection.countDocuments(new Document("dataset_id", streamNs)) == defaults.count())
      assert(streamAlerts.filter(col("active")).count() == defaults.filter(col("active")).count())
      val empty = AlertStorage.streamingCampaigns(spark, ns + "-missing", config)
      assert(AlertRules.evaluate(empty, cutoff).count() == 0)
      println("PASS real C07 MongoDB windows -> campaign aggregation -> C08 evaluations and empty-source handling")
      try { AlertConfig(minCtr = Double.NaN); sys.error("Accepted invalid threshold") }
      catch { case _: IllegalArgumentException => () }
      try { AlertRules.evaluate(metrics.limit(1).unionByName(metrics.limit(1)), cutoff); sys.error("Accepted duplicate campaigns") }
      catch { case _: IllegalArgumentException => () }
      campaignSnapshot.unpersist(); defaults.unpersist(); metrics.unpersist(); events.unpersist()
    } finally { client.close(); spark.stop() }
  }
}
