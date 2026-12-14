import com.mongodb.client.MongoClients
import org.bson.Document
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import com.mongodb.client.model.{FindOneAndUpdateOptions, ReturnDocument}

/** One checkpointed query owns each dataset namespace. Both writers are retry-safe. */
object LivePipelineSink {
  def claim(namespace: String, owner: String, config: MongoConfig): Unit = {
    val client = MongoClients.create(config.uri)
    try {
      val run = client.getDatabase(config.database).getCollection("pipeline_runs")
        .findOneAndUpdate(new Document("_id", namespace),
          new Document("$setOnInsert", new Document("owner", owner)),
          new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER))
      require(run.getString("owner") == owner,
        "Dataset namespace belongs to another source/checkpoint configuration; choose a fresh STREAM_DATASET_ID")
    } finally client.close()
  }

  def write(batch: DataFrame, batchId: Long, namespace: String, config: MongoConfig): Unit = {
    batch.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val adapted = batch.withColumn("window", struct(
        col("window_start").as("start"), col("window_end").as("end")))
      SparkMongoSink.writeBatch(adapted, batchId, namespace, "hll", config)
      // Read the persisted maximum so a late update or an empty/retried batch
      // cannot regress the observation cutoff or advance it using wall-clock time.
      val client = MongoClients.create(config.uri)
      val latest = try Option(client.getDatabase(config.database).getCollection("streaming_metrics")
        .find(new Document("dataset_id", namespace).append("source", "streaming"))
        .sort(new Document("observed_through_seconds", -1)).first())
        .flatMap(d => Option(d.get("observed_through_seconds")))
        .map(_.asInstanceOf[Number].longValue()) finally client.close()
      latest.foreach { cutoff =>
        val campaigns = AlertStorage.streamingCampaigns(batch.sparkSession, namespace, config)
        AlertStorage.write(AlertRules.evaluate(campaigns, cutoff, AlertConfig.fromEnv()), config)
      }
    } finally batch.unpersist()
  }
}
