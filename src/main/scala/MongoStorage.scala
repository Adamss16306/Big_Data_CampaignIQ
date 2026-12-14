import com.mongodb.client.MongoClients
import com.mongodb.client.model.{CreateCollectionOptions, IndexOptions, ReplaceOptions, ValidationOptions}
import org.bson.Document
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

case class MongoConfig(uri: String = sys.env.getOrElse("MONGO_URI", "mongodb://localhost:27018"),
    database: String = sys.env.getOrElse("MONGO_DATABASE", "campaigniq"))

/** C06 collection design and import of real batch exports using the Java driver.
  * Streaming and alert keys are defined here; SparkMongoSink and AlertStorage supply their writers.
  */
object MongoStorage {
  val keys = Map(
    "historical_metrics" -> Seq("dataset_id", "source", "campaign"),
    "streaming_metrics" -> Seq("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds"),
    "window_metrics" -> Seq("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds"),
    "alerts" -> Seq("dataset_id", "source", "campaign", "rule"),
    "benchmark_counts" -> Seq("dataset_id", "run_id", "campaign"),
    "benchmark_trials" -> Seq("dataset_id", "run_id", "algorithm", "trial"))
  val batchCollections = Seq("historical_metrics", "window_metrics", "benchmark_counts", "benchmark_trials")

  def initialize(c: MongoConfig): Unit = {
    val client = MongoClients.create(c.uri)
    try {
      val database = client.getDatabase(c.database)
      val existing = database.listCollectionNames().into(new java.util.ArrayList[String]()).asScala.toSet
      keys.foreach { case (name, fields) =>
        val properties = fields.map(f => s"\"$f\":{\"bsonType\":${if (f == "trial" || f.endsWith("_seconds")) "[\"int\",\"long\"]" else "\"string\""}}")
          .mkString(",")
        val validator = Document.parse(s"""{"$$jsonSchema":{"bsonType":"object","required":[${fields.map(f => s"\"$f\"").mkString(",")}],"properties":{$properties}}}""")
        if (!existing.contains(name)) database.createCollection(name,
          new CreateCollectionOptions().validationOptions(new ValidationOptions().validator(validator)))
        val collection = database.getCollection(name)
        val unique = new Document()
        fields.foreach(f => unique.append(f, 1))
        collection.createIndex(unique, new IndexOptions().unique(true).name("logical_identity"))
        collection.createIndex(new Document("dataset_id", 1).append("campaign", 1))
        if (name.endsWith("metrics") && name != "historical_metrics")
          collection.createIndex(new Document("dataset_id", 1).append("window_start_seconds", 1))
        if (name == "alerts") collection.createIndex(new Document("dataset_id", 1).append("active", 1))
        if (name == "streaming_metrics") collection.createIndex(new Document("dataset_id", 1)
          .append("source", 1).append("observed_through_seconds", -1))
      }
    } finally client.close()
  }

  /** Import only completed historical/benchmark JSON exports. No streaming callback or connector. */
  def importBatch(root: String, c: MongoConfig): Unit = {
    // Validate every export before opening a client or initializing/writing collections.
    // Otherwise an unfinished later export can leave earlier collections partially imported.
    val exports = batchCollections.map { name =>
      val directory = Paths.get(root, name)
      require(Files.isDirectory(directory), s"Missing batch export directory: $directory")
      require(Files.isRegularFile(directory.resolve("_SUCCESS")), s"Unfinished batch export: $directory (missing _SUCCESS)")
      val files = Files.list(directory)
      val parts = try files.iterator().asScala.filter(p => Files.isRegularFile(p) &&
        p.getFileName.toString.startsWith("part-") && p.getFileName.toString.endsWith(".json"))
        .toVector.sortBy(_.toString) finally files.close()
      require(parts.nonEmpty, s"No batch JSON parts for $name")
      (name, parts)
    }
    initialize(c)
    val client = MongoClients.create(c.uri)
    try {
      exports.foreach { case (name, parts) =>
        val seen = scala.collection.mutable.HashSet.empty[String]
        parts.foreach { part =>
          val lines = Files.lines(part)
          try lines.iterator().asScala.filter(_.trim.nonEmpty).foreach { line =>
            val document = Document.parse(line)
            val identity = new Document()
            keys(name).foreach { field =>
              require(document.get(field) != null, s"Missing identity field $field in $name")
              identity.append(field, document.get(field))
            }
            require(seen.add(identity.toJson), s"Duplicate identity in $name export")
            // Omit _id so existing MongoDB identities survive replacement imports.
            client.getDatabase(c.database).getCollection(name).replaceOne(identity, document, new ReplaceOptions().upsert(true))
          } finally lines.close()
        }
        println(s"Stored $name: ${seen.size} real batch documents")
      }
    } finally client.close()
  }
}

object StoreAnalytics {
  def main(args: Array[String]): Unit = {
    require(args.length <= 1, "Usage: StoreAnalytics [analytics-output]")
    val config = MongoConfig()
    MongoStorage.importBatch(args.headOption.getOrElse("analytics-output"), config)
  }
}
