import com.mongodb.client.MongoClients
import com.mongodb.client.model.{BulkWriteOptions, UpdateOneModel, UpdateOptions}
import com.mongodb.MongoBulkWriteException
import org.bson.Document
import org.bson.conversions.Bson
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel
import scala.jdk.CollectionConverters._

/** C07: consume complete campaign/window aggregate snapshots, never raw events or deltas. */
object SparkMongoSink {
  private val counts = Seq("impressions", "clicks", "conversions", "unique_impression_users")
  private val integralTypes = Set[DataType](ByteType, ShortType, IntegerType, LongType)

  def normalize(batch: DataFrame, datasetId: String, uniqueUsersMethod: String): DataFrame = {
    require(!batch.isStreaming, "Use start() for streaming frames; writeBatch() accepts a foreachBatch DataFrame")
    require(datasetId.trim.nonEmpty, "A stable dataset/checkpoint namespace is required")
    require(Set("exact", "hll").contains(uniqueUsersMethod), "uniqueUsersMethod must be exact or hll")
    val required = Seq("campaign", "total_cost") ++ counts
    require(required.forall(batch.columns.contains), s"Required fields: ${required.mkString(", ")}")
    require(batch.schema("campaign").dataType == StringType, "campaign must be a string")
    counts.foreach(c => require(integralTypes.contains(batch.schema(c).dataType), s"$c must be an integral count"))
    require(Set[DataType](DoubleType, FloatType, LongType, IntegerType).contains(batch.schema("total_cost").dataType),
      "total_cost must be numeric")
    val timed = if (batch.columns.contains("window_start_seconds") && batch.columns.contains("window_end_seconds")) {
      Seq("window_start_seconds", "window_end_seconds").foreach(c =>
        require(integralTypes.contains(batch.schema(c).dataType), s"$c must be integral seconds"))
      batch
    } else {
      require(batch.columns.contains("window"), "Supply window.start/end timestamps or window_start/end_seconds")
      val windowType = batch.schema("window").dataType
      require(windowType.isInstanceOf[StructType], "window must be a struct")
      val fields = windowType.asInstanceOf[StructType]
      require(Seq("start", "end").forall(n => fields.fieldNames.contains(n) && fields(n).dataType == TimestampType),
        "window.start and window.end must be Spark timestamps")
      // Reject fractional seconds rather than silently changing logical window identities.
      require(batch.filter((unix_micros(col("window.start")) % 1000000L =!= 0L) ||
        (unix_micros(col("window.end")) % 1000000L =!= 0L)).limit(1).count() == 0, "Windows must use whole seconds")
      batch.withColumn("window_start_seconds", unix_seconds(col("window.start")))
        .withColumn("window_end_seconds", unix_seconds(col("window.end")))
    }
    val canonical = timed.select((Seq(col("campaign")) ++
      Seq("window_start_seconds", "window_end_seconds").map(c => col(c).cast("long").as(c)) ++
      counts.map(c => col(c).cast("long").as(c)) ++ Seq(col("total_cost").cast("double")) ++
      Seq("observed_through_seconds", "last_impression_seconds").filter(timed.columns.contains).map(col)): _*)
    CampaignAnalytics.withRates(canonical)
      .withColumn("dataset_id", lit(datasetId)).withColumn("source", lit("streaming"))
      .withColumn("unique_users_method", lit(uniqueUsersMethod))
  }

  def writeBatch(batch: DataFrame, batchId: Long, datasetId: String,
      uniqueUsersMethod: String, config: MongoConfig): Unit = {
    require(batchId >= 0, "batchId must be nonnegative")
    val ownsBatchCache = batch.storageLevel == StorageLevel.NONE
    if (ownsBatchCache) batch.persist(StorageLevel.MEMORY_AND_DISK)
    var metrics: DataFrame = null
    try {
      metrics = normalize(batch, datasetId, uniqueUsersMethod).persist(StorageLevel.MEMORY_AND_DISK)
      // Consume the whole batch, including empty batches from stateful upstream queries.
      if (metrics.count() > 0) {
        val invalidCounts = counts.map(c => col(c).isNull || col(c) < 0L).reduce(_ || _)
        val invalid = col("campaign").isNull || length(trim(col("campaign"))) === 0 || invalidCounts ||
          col("window_start_seconds").isNull || col("window_end_seconds").isNull ||
          col("window_start_seconds") < 0 || col("window_start_seconds") % 300 =!= 0 ||
          col("window_end_seconds") - col("window_start_seconds") =!= 300 ||
          col("total_cost").isNull || isnan(col("total_cost")) || col("total_cost") < 0 || col("total_cost") > Double.MaxValue
        require(metrics.filter(invalid).limit(1).count() == 0, "Invalid campaign/window metrics; batch was not written")
        val identity = Seq("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds")
        require(metrics.groupBy(identity.map(col): _*).count().filter(col("count") > 1).limit(1).count() == 0,
          "Duplicate campaign/window keys; supply one complete aggregate per key")
        val output = metrics.withColumn("batch_id", lit(batchId))
        val json = output.select(to_json(struct(output.columns.map(col): _*), Map("ignoreNullFields" -> "false")).as("value"))
        json.foreachPartition { input: Iterator[Row] =>
          val rows = input.map(_.getString(0))
          if (rows.hasNext) {
            val client = MongoClients.create(config.uri)
            try {
              val collection = client.getDatabase(config.database).getCollection("streaming_metrics")
              rows.grouped(512).foreach { chunk =>
                val writes = chunk.map { json =>
                  val document = Document.parse(json)
                  val key = new Document()
                  identity.foreach(field => key.append(field, document.get(field)))
                  // Atomic per-document version check: replaying an older batch cannot roll a newer window back.
                  val condition = new Document("$lte", List[AnyRef](
                    new Document("$ifNull", List[AnyRef]("$batch_id", Long.box(-1)).asJava), Long.box(batchId)).asJava)
                  val replacement = new Document("$mergeObjects", List[AnyRef]("$$ROOT", new Document("$literal", document)).asJava)
                  val stage = new Document("$replaceWith", new Document("$cond", List[AnyRef](condition, replacement, "$$ROOT").asJava))
                  new UpdateOneModel[Document](key, List[Bson](stage).asJava, new UpdateOptions().upsert(true))
                }.asJava
                // Two speculative/retried tasks may race on the first insert; retry only duplicate-key races.
                var done = false
                var attempt = 0
                while (!done) {
                  try { collection.bulkWrite(writes, new BulkWriteOptions().ordered(false)); done = true }
                  catch {
                    case e: MongoBulkWriteException if attempt < 2 && e.getWriteConcernError == null &&
                        !e.getWriteErrors.isEmpty && e.getWriteErrors.asScala.forall(_.getCode == 11000) => attempt += 1
                  }
                }
              }
            } finally client.close()
          }
        }
      }
    } finally {
      if (metrics != null) metrics.unpersist()
      if (ownsBatchCache) batch.unpersist()
    }
  }

  def start(aggregates: DataFrame, checkpointPath: String, datasetId: String,
      uniqueUsersMethod: String, config: MongoConfig = MongoConfig(),
      trigger: Trigger = Trigger.ProcessingTime("5 seconds")): StreamingQuery = {
    require(aggregates.isStreaming, "start() requires an aggregated streaming DataFrame")
    require(checkpointPath.trim.nonEmpty && datasetId.trim.nonEmpty, "Checkpoint and namespace must be explicit")
    require(Set("exact", "hll").contains(uniqueUsersMethod), "uniqueUsersMethod must be exact or hll")
    MongoStorage.initialize(config)
    aggregates.writeStream.outputMode("update").option("checkpointLocation", checkpointPath)
      .trigger(trigger).foreachBatch { (batch: DataFrame, batchId: Long) =>
        writeBatch(batch, batchId, datasetId, uniqueUsersMethod, config)
      }.start()
  }
}
