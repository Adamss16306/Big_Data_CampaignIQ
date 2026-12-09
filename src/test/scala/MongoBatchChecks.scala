import com.mongodb.client.MongoClients
import org.bson.Document
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

/** C06 checks against real batch JSON and a dedicated MongoDB test database. */
object MongoBatchChecks {
  def main(args: Array[String]): Unit = {
    require(sys.env.get("TEST_MONGO").contains("true"), "Set TEST_MONGO=true and a dedicated MONGO_DATABASE")
    require(sys.env.get("MONGO_DATABASE").exists(_.contains("test")), "Use a dedicated test database")
    val config = MongoConfig()
    MongoStorage.initialize(config)
    MongoStorage.importBatch("analytics-output", config)
    MongoStorage.importBatch("analytics-output", config)
    val client = MongoClients.create(config.uri)
    try {
      val database = client.getDatabase(config.database)
      MongoStorage.batchCollections.foreach { name =>
        val listing = Files.list(Paths.get("analytics-output", name))
        val parts = try listing.iterator().asScala.filter(_.getFileName.toString.endsWith(".json")).toVector finally listing.close()
        val expected = parts.flatMap { p =>
          val lines = Files.lines(p)
          try lines.iterator().asScala.filter(_.trim.nonEmpty).map(Document.parse).toVector finally lines.close()
        }
        val collection = database.getCollection(name)
        assert(collection.countDocuments() == expected.size, s"Duplicated or missing $name documents")
        expected.foreach { document =>
          val key = new Document()
          MongoStorage.keys(name).foreach(f => key.append(f, document.get(f)))
          val stored = collection.find(key).first()
          assert(stored != null, s"Missing $name document")
          stored.remove("_id")
          assert(stored == document, s"Incorrect $name document")
        }
        val indexes = collection.listIndexes().into(new java.util.ArrayList[Document]()).asScala
        assert(indexes.exists(d => d.getString("name") == "logical_identity" && d.getBoolean("unique")))
        println(s"PASS $name: ${expected.size} real batch documents match after two imports")
      }
      assert(database.getCollection("alerts").countDocuments() == 0)
      assert(database.getCollection("streaming_metrics").countDocuments() == 0)
      println("PASS C06: real batch storage, indexes and empty future-feature collections")
    } finally client.close()
  }
}
