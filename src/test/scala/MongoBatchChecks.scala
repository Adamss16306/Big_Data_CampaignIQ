import com.mongodb.client.MongoClients
import org.bson.Document
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets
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

      def snapshot(): Map[String, Vector[String]] = MongoStorage.keys.keys.map { name =>
        val documents = database.getCollection(name).find().into(new java.util.ArrayList[Document]())
        name -> documents.asScala.map(_.toJson).toVector.sorted
      }.toMap

      // Try an unfinished export in every position, especially the last directory.
      // Real exported metrics keep their values; a fresh dataset namespace makes any
      // accidental early upserts observable even after importing the baseline twice.
      MongoStorage.batchCollections.foreach { unfinished =>
        val fixture = Files.createTempDirectory("campaigniq-unfinished-export-")
        try {
          MongoStorage.batchCollections.foreach { name =>
            val directory = Files.createDirectories(fixture.resolve(name))
            val listing = Files.list(Paths.get("analytics-output", name))
            val part = try listing.iterator().asScala.find(p => p.getFileName.toString.startsWith("part-") &&
              p.getFileName.toString.endsWith(".json") && Files.size(p) > 0).get finally listing.close()
            val lines = Files.lines(part)
            val document = try Document.parse(lines.iterator().asScala.find(_.trim.nonEmpty).get) finally lines.close()
            document.put("dataset_id", s"incomplete-export-test-$unfinished")
            Files.write(directory.resolve("part-00000.json"), (document.toJson + "\n").getBytes(StandardCharsets.UTF_8))
            if (name != unfinished) Files.createFile(directory.resolve("_SUCCESS"))
          }
          val before = snapshot()
          val rejected = try {
            MongoStorage.importBatch(fixture.toString, config)
            false
          } catch {
            case e: IllegalArgumentException =>
              assert(e.getMessage.contains("_SUCCESS") && e.getMessage.contains(unfinished))
              true
          }
          assert(rejected, s"Accepted unfinished $unfinished export")
          assert(snapshot() == before, s"Unfinished $unfinished export changed target collections")
          println(s"PASS incomplete $unfinished export rejected before writes; all collections unchanged")
        } finally {
          val paths = Files.walk(fixture)
          try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(p => Files.delete(p))
          finally paths.close()
        }
      }
    } finally client.close()
  }
}
