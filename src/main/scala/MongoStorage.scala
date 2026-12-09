import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.spark.sql.functions._
import com.mongodb.client.MongoClients
import com.mongodb.client.model.IndexOptions
import org.bson.Document
import scala.jdk.CollectionConverters._

case class MongoConfig(uri: String = sys.env.getOrElse("MONGO_URI", "mongodb://localhost:27018"),
    database: String = sys.env.getOrElse("MONGO_DATABASE", "campaigniq"))

object MongoStorage {
  val metricFields = Seq("campaign", "dataset_id", "source", "impressions", "clicks", "conversions",
    "unique_impression_users", "total_cost", "ctr", "observed_cvr_proxy")
  val keys = Map(
    "historical_metrics" -> Seq("dataset_id", "source", "campaign"),
    "streaming_metrics" -> Seq("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds"),
    "window_metrics" -> Seq("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds"),
    "alerts" -> Seq("dataset_id", "source", "campaign", "rule"),
    "benchmark_counts" -> Seq("dataset_id", "run_id", "campaign"),
    "benchmark_trials" -> Seq("dataset_id", "run_id", "algorithm", "trial"))

  def initialize(c: MongoConfig): Unit = {
    val client = MongoClients.create(c.uri)
    try {
      val database = client.getDatabase(c.database)
      val existing = database.listCollectionNames().into(new java.util.ArrayList[String]()).asScala.toSet
      keys.foreach { case (name, fields) =>
        // Keep validators extensible for additional metrics from the streaming module.
        val properties = fields.map(f => s"\"$f\":{\"bsonType\":${if (f == "trial" || f.endsWith("_seconds")) "[\"int\",\"long\"]" else "\"string\""}}")
          .mkString(",")
        val validator = Document.parse(s"""{"$$jsonSchema":{"bsonType":"object","required":[${fields.map(f => s"\"$f\"").mkString(",")}],"properties":{$properties}}}""")
        if (!existing.contains(name)) database.createCollection(name,
          new com.mongodb.client.model.CreateCollectionOptions().validationOptions(
            new com.mongodb.client.model.ValidationOptions().validator(validator)))
        val collection = database.getCollection(name)
        val unique = new Document()
        fields.foreach(f => unique.append(f, 1))
        collection.createIndex(unique, new IndexOptions().unique(true).name("logical_identity"))
        collection.createIndex(new Document("dataset_id", 1).append("campaign", 1))
        if (name.endsWith("metrics") && name != "historical_metrics")
          collection.createIndex(new Document("dataset_id", 1).append("window_start_seconds", 1))
        if (name == "alerts") collection.createIndex(new Document("dataset_id", 1).append("active", 1))
      }
    } finally client.close()
  }

  def identified(df: DataFrame, collection: String): DataFrame = {
    val fields = keys.getOrElse(collection, throw new IllegalArgumentException(s"Unknown collection: $collection"))
    require(fields.forall(df.columns.contains), s"$collection requires ${fields.mkString(", ")}")
    require(df.filter(fields.map(f => col(f).isNull).reduce(_ || _)).limit(1).count() == 0, "Null identity field")
    require(df.groupBy(fields.map(col): _*).count().filter(col("count") > 1).limit(1).count() == 0,
      s"Duplicate logical keys in $collection batch; pass one complete aggregate per key")
    df.withColumn("_id", sha2(to_json(struct(fields.map(col): _*)), 256))
  }

  def upsert(df: DataFrame, collection: String, c: MongoConfig): Unit = {
    identified(df, collection).write.format("mongodb").mode(SaveMode.Append)
      .option("connection.uri", c.uri).option("database", c.database).option("collection", collection)
      .option("operationType", "replace").option("idFieldList", "_id")
      .option("upsertDocument", "true").option("ignoreNullValues", "false").save()
  }

  /** foreachBatch adapter for complete campaign/window aggregates (update or complete output mode).
    * datasetId must identify the replay/data source and remain stable across checkpoint recovery.
    * last_impression_seconds and an event-time cutoff are required before conversion alerts are evaluated.
    */
  def writeStreamingBatch(batch: DataFrame, datasetId: String, c: MongoConfig): Unit = {
    require(metricFields.filterNot(Set("dataset_id", "source")).forall(batch.columns.contains),
      s"Streaming batch must supply ${metricFields.mkString(", ")}")
    val metrics = batch.withColumn("dataset_id", lit(datasetId)).withColumn("source", lit("streaming")).cache()
    try {
      require(metrics.columns.contains("window_start_seconds") && metrics.columns.contains("window_end_seconds"))
      require(metrics.filter(col("window_end_seconds") - col("window_start_seconds") =!= 300).limit(1).count() == 0,
        "Expected five-minute windows")
      upsert(metrics, "streaming_metrics", c)
    } finally metrics.unpersist()
  }
}

object StoreAnalytics {
  def main(args: Array[String]): Unit = {
    require(args.length <= 1, "Usage: StoreAnalytics [analytics-output]")
    val root = args.headOption.getOrElse("analytics-output")
    val spark = CampaignAnalytics.session("CampaignIQ - MongoDB Analytics Storage")
    try {
      val config = MongoConfig(); MongoStorage.initialize(config)
      Seq("historical_metrics", "window_metrics", "alerts", "benchmark_counts", "benchmark_trials").foreach { name =>
        // Preserve longs and rates exactly; schema inferred consistently across the full small export.
        val df = spark.read.json(s"$root/$name")
        MongoStorage.upsert(df, name, config)
        println(s"Upserted $name: ${df.count()} documents")
      }
    } finally spark.stop()
  }
}
