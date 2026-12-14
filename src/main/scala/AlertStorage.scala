import com.mongodb.client.MongoClients
import com.mongodb.client.model.{BulkWriteOptions, UpdateOneModel, UpdateOptions}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.bson.Document
import org.bson.conversions.Bson
import scala.jdk.CollectionConverters._

object AlertStorage {
  /** Write all rule evaluations, including cleared/pending ones, so obsolete active alerts are cleared. */
  def write(evaluations: DataFrame, config: MongoConfig): Unit = {
    require(!evaluations.isStreaming, "Write a completed alert snapshot")
    val keys = MongoStorage.keys("alerts")
    require((keys ++ Seq("observed_through_seconds", "status", "active")).forall(evaluations.columns.contains))
    val json = evaluations.select(to_json(struct(evaluations.columns.map(col): _*), Map("ignoreNullFields" -> "false")))
    val client = MongoClients.create(config.uri)
    try {
      val rows = json.toLocalIterator().asScala
      rows.grouped(512).foreach { group =>
        val writes = group.map { row =>
          val doc = Document.parse(row.getString(0))
          val key = new Document(); keys.foreach(k => key.append(k, doc.get(k)))
          val cutoff = doc.get("observed_through_seconds")
          val allowed = new Document("$lte", List[AnyRef](new Document("$ifNull",
            List[AnyRef]("$observed_through_seconds", Long.box(-1)).asJava), cutoff).asJava)
          val updated = new Document("$mergeObjects", List[AnyRef]("$$ROOT", new Document("$literal", doc)).asJava)
          val stage = new Document("$replaceWith", new Document("$cond", List[AnyRef](allowed, updated, "$$ROOT").asJava))
          new UpdateOneModel[Document](key, List[Bson](stage).asJava, new UpdateOptions().upsert(true))
        }.asJava
        client.getDatabase(config.database).getCollection("alerts").bulkWrite(writes, new BulkWriteOptions().ordered(false))
      }
    } finally client.close()
  }

  /** Campaign totals; exact last-impression time when available, conservative window-end fallback for legacy rows. */
  def streamingCampaigns(spark: SparkSession, datasetId: String, config: MongoConfig): DataFrame = {
    require(datasetId.trim.nonEmpty)
    val client = MongoClients.create(config.uri)
    try {
      val group = Document.parse("""{"$group":{"_id":"$campaign",
        "impressions":{"$sum":"$impressions"},"clicks":{"$sum":"$clicks"},
        "conversions":{"$sum":"$conversions"},"total_cost":{"$sum":"$total_cost"},
        "last_impression_seconds":{"$max":{"$cond":[{"$gt":["$impressions",0]},
          {"$ifNull":["$last_impression_seconds","$window_end_seconds"]},null]}}}}""")
      val pipeline = List[Bson](new Document("$match", new Document("dataset_id", datasetId).append("source", "streaming")), group)
      val cursor = client.getDatabase(config.database).getCollection("streaming_metrics")
        .aggregate(pipeline.asJava).allowDiskUse(true).iterator()
      val rows = try cursor.asScala.map { doc =>
        def count(field: String): Long = doc.get(field).asInstanceOf[Number].longValue()
        org.apache.spark.sql.Row(doc.getString("_id"), count("impressions"), count("clicks"), count("conversions"),
          doc.get("total_cost").asInstanceOf[Number].doubleValue(),
          Option(doc.get("last_impression_seconds")).map(v => Long.box(v.asInstanceOf[Number].longValue())).orNull)
      }.toVector finally cursor.close()
      val schema = new org.apache.spark.sql.types.StructType()
        .add("campaign", "string").add("impressions", "long").add("clicks", "long").add("conversions", "long")
        .add("total_cost", "double").add("last_impression_seconds", "long")
      spark.createDataFrame(rows.asJava, schema)
        .withColumn("dataset_id", lit(datasetId)).withColumn("source", lit("streaming"))
    } finally client.close()
  }
}

object GenerateAlerts {
  def main(args: Array[String]): Unit = {
    require(args.length <= 3, "Usage: GenerateAlerts [events.jsonl] [output-directory] [--store]")
    require(args.length < 3 || args(2) == "--store", "Third argument must be --store")
    val spark = CampaignAnalytics.session("CampaignIQ - Rule-based Alerts")
    try {
      val path = args.headOption.getOrElse("dataset/campaign_events_demo.jsonl")
      val output = args.lift(1).getOrElse("analytics-output")
      val events = CampaignAnalytics.readEvents(spark, path)
      val cutoff = events.agg(max("event_time_seconds")).first().getLong(0)
      val metrics = CampaignAnalytics.historical(events)
        .withColumn("dataset_id", lit(CampaignAnalytics.fingerprint(path))).withColumn("source", lit("historical"))
      val alerts = AlertRules.evaluate(metrics, cutoff, AlertConfig.fromEnv()).cache()
      CampaignAnalytics.writeJson(alerts, s"$output/alerts")
      if (args.lift(2).contains("--store")) { val c = MongoConfig(); MongoStorage.initialize(c); AlertStorage.write(alerts, c) }
      alerts.groupBy("rule", "status").count().orderBy("rule", "status").show(false)
      alerts.unpersist(); events.unpersist()
    } finally spark.stop()
  }
}

object StreamingAlerts {
  def main(args: Array[String]): Unit = {
    require(args.length == 2, "Usage: StreamingAlerts dataset-namespace observed-through-event-seconds")
    val spark = CampaignAnalytics.session("CampaignIQ - Stored Streaming Alerts")
    var metrics: DataFrame = null
    try {
      val c = MongoConfig(); MongoStorage.initialize(c)
      metrics = AlertStorage.streamingCampaigns(spark, args(0), c)
      val alerts = AlertRules.evaluate(metrics, args(1).toLong, AlertConfig.fromEnv())
      AlertStorage.write(alerts, c)
      alerts.groupBy("rule", "status").count().show(false)
    } finally { if (metrics != null) metrics.unpersist(); spark.stop() }
  }
}
