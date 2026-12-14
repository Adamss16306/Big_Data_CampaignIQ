import com.mongodb.client.MongoClients
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.bson.Document
import java.nio.file.{Files, Path, Paths}
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.jdk.CollectionConverters._

/** Real events + a real local MongoDB instance. No fabricated records or mocked services. */
object SparkMongoSinkChecks {
  def main(args: Array[String]): Unit = {
    require(sys.env.get("TEST_MONGO").contains("true"), "Set TEST_MONGO=true")
    require(sys.env.get("MONGO_DATABASE").exists(_.contains("test")), "Use a dedicated test database")
    val spark = CampaignAnalytics.session("CampaignIQ C07 Integration Checks")
    val config = MongoConfig()
    val client = MongoClients.create(config.uri)
    val namespace = "c07-" + UUID.randomUUID().toString
    val collection = client.getDatabase(config.database).getCollection("streaming_metrics")
    val work = Paths.get("analytics-output", namespace)
    Files.createDirectories(work)
    try {
      MongoStorage.initialize(config)
      val events = CampaignAnalytics.readEvents(spark, "dataset/campaign_events.jsonl")
      val reference = CampaignAnalytics.windows(events).cache()
      val firstHalf = events.filter(col("event_time_seconds") < 2500000)
      val early = CampaignAnalytics.windows(firstHalf).cache()
      SparkMongoSink.writeBatch(early, 0, namespace, "exact", config)
      SparkMongoSink.writeBatch(early, 0, namespace, "exact", config)
      assert(collection.countDocuments(new Document("dataset_id", namespace)) == early.count(), "Replay duplicated windows")
      SparkMongoSink.writeBatch(reference, 1, namespace, "exact", config)
      verify(reference, namespace, spark, collection)
      SparkMongoSink.writeBatch(early, 0, namespace, "exact", config)
      verify(reference, namespace, spark, collection)
      SparkMongoSink.writeBatch(reference.limit(0), 2, namespace, "exact", config)
      verify(reference, namespace, spark, collection)
      println("PASS real-window batch retries, updated snapshots, stale-batch rejection, empty batch and null rates")
      // Invalid real rows must be rejected before any write.
      def rejects(frame: DataFrame, name: String): Unit = {
        val id = namespace + "-invalid-" + name
        try { SparkMongoSink.writeBatch(frame, 0, id, "exact", config); sys.error(s"Accepted $name") }
        catch { case _: IllegalArgumentException => () }
        assert(collection.countDocuments(new Document("dataset_id", id)) == 0)
      }
      rejects(reference.limit(1).unionByName(reference.limit(1)), "duplicate")
      rejects(reference.limit(1).drop("impressions"), "missing-field")
      rejects(reference.filter(col("impressions") > 0).limit(1).withColumn("impressions", -col("impressions")), "negative-count")
      val nested = reference.withColumn("window", struct(timestamp_seconds(col("window_start_seconds")).as("start"),
        timestamp_seconds(col("window_end_seconds")).as("end"))).drop("window_start_seconds", "window_end_seconds")
      SparkMongoSink.writeBatch(nested, 3, namespace, "exact", config)
      verify(reference, namespace, spark, collection)
      println("PASS input rejection without writes and native Spark window.start/end normalization")
      // Run a genuine stateful Structured Streaming query on two chunks of the shared real event file.
      val input = work.resolve("input"); Files.createDirectories(input)
      val checkpoint = work.resolve("checkpoint")
      val raw = Files.readAllLines(Paths.get("dataset/campaign_events.jsonl"), StandardCharsets.UTF_8).asScala
      val (left, right) = raw.partition(line => Document.parse(line).get("event_time_seconds").asInstanceOf[Number].longValue() < 2500000L)
      Files.write(input.resolve("first.json"), left.asJava, StandardCharsets.UTF_8)
      def aggregates(): DataFrame = {
        val source = spark.readStream.schema(CampaignAnalytics.eventSchema).json(input.toString)
        val grouped = source.withColumn("event_time", timestamp_seconds(col("event_time_seconds")))
          .groupBy(col("campaign"), window(col("event_time"), "5 minutes")).agg(
            sum(when(col("event_type") === "impression", 1L).otherwise(0L)).as("impressions"),
            sum(when(col("event_type") === "click", 1L).otherwise(0L)).as("clicks"),
            sum(when(col("event_type") === "conversion", 1L).otherwise(0L)).as("conversions"),
            approx_count_distinct(when(col("event_type") === "impression", col("uid")), .05).as("unique_impression_users"),
            sum(when(col("event_type") === "impression", col("cost")).otherwise(0.0)).as("total_cost"))
        grouped
      }
      val streamNamespace = namespace + "-checkpoint"
      val firstQuery = SparkMongoSink.start(aggregates(), checkpoint.toString, streamNamespace, "hll", config, Trigger.AvailableNow())
      assert(firstQuery.awaitTermination(120000), "Initial stream did not finish")
      assert(collection.countDocuments(new Document("dataset_id", streamNamespace)) == early.count())
      Files.write(input.resolve("second.json"), right.asJava, StandardCharsets.UTF_8)
      val restarted = SparkMongoSink.start(aggregates(), checkpoint.toString, streamNamespace, "hll", config, Trigger.AvailableNow())
      assert(restarted.awaitTermination(120000), "Restarted stream did not finish")
      val expectedHll = events.withColumn("window_start_seconds", floor(col("event_time_seconds") / 300).cast("long") * 300)
        .groupBy("campaign", "window_start_seconds").agg(
          approx_count_distinct(when(col("event_type") === "impression", col("uid")), .05).as("expected_users"))
      val expected = reference.drop("unique_impression_users").join(expectedHll, Seq("campaign", "window_start_seconds"))
        .withColumnRenamed("expected_users", "unique_impression_users")
      verify(expected, streamNamespace, spark, collection)
      val retryQuery = SparkMongoSink.start(aggregates(), checkpoint.toString, streamNamespace, "hll", config, Trigger.AvailableNow())
      assert(retryQuery.awaitTermination(120000), "No-new-data restart did not finish")
      verify(expected, streamNamespace, spark, collection)
      println(s"PASS Structured Streaming foreachBatch, HLL snapshots and checkpoint restart: ${reference.count()} windows match real-data batch reference")
      early.unpersist(); reference.unpersist(); events.unpersist()
    } finally {
      spark.streams.active.foreach(_.stop())
      client.close(); spark.stop()
    }
  }

  private def verify(reference: DataFrame, dataset: String, spark: SparkSession,
      collection: com.mongodb.client.MongoCollection[Document]): Unit = {
    val stored = collection.find(new Document("dataset_id", dataset)).into(new java.util.ArrayList[Document]()).asScala
    assert(stored.size == reference.count(), s"Wrong window count for $dataset")
    val byKey = stored.map(d => (d.getString("campaign"), d.get("window_start_seconds").asInstanceOf[Number].longValue()) -> d).toMap
    reference.collect().foreach { row =>
      val doc = byKey((row.getAs[String]("campaign"), row.getAs[Long]("window_start_seconds")))
      Seq("impressions", "clicks", "conversions", "unique_impression_users", "window_end_seconds").foreach { field =>
        assert(doc.get(field).asInstanceOf[Number].longValue() == row.getAs[Long](field), s"Wrong $field")
      }
      val cost = doc.get("total_cost").asInstanceOf[Number].doubleValue()
      assert(math.abs(cost - row.getAs[Double]("total_cost")) < 1e-10)
      Seq("ctr", "observed_cvr_proxy").foreach { field =>
        val expected = row.getAs[java.lang.Double](field)
        if (expected == null) assert(doc.containsKey(field) && doc.get(field) == null, s"Missing null $field")
        else assert(math.abs(doc.get(field).asInstanceOf[Number].doubleValue() - expected) < 1e-10)
      }
    }
  }
}
