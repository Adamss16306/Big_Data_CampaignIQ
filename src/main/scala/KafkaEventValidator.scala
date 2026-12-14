
import org.apache.kafka.clients.consumer._
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import com.fasterxml.jackson.databind.ObjectMapper

import java.time.Duration
import java.util.Properties
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.io.Source
import scala.util.Using

object KafkaEventValidator {

  def main(args: Array[String]): Unit = {

    /* Load validation configuration */
    val inputPath = sys.env.getOrElse(
      "CRITEO_EVENTS_PATH",
      "dataset/campaign_events_demo.jsonl"
    )

    val bootstrapServers = sys.env.getOrElse(
      "KAFKA_BOOTSTRAP_SERVERS",
      "localhost:9092"
    )

    val topic = sys.env.getOrElse(
      "KAFKA_TOPIC",
      "campaign_events_test_full"
    )

    val mapper = new ObjectMapper()

    /* Load original events */
    val originalEvents = Using.resource(
      Source.fromFile(inputPath, "UTF-8")
    ) { source =>
      source.getLines()
        .filter(_.trim.nonEmpty)
        .toVector
    }

    val expectedCounts = originalEvents.groupMapReduce(
      identity
    )(_ => 1)(_ + _)

    val expectedIds = originalEvents.map { event =>
      mapper.readTree(event).path("event_id").asText()
    }

    val receivedEvents = mutable.ArrayBuffer.empty[String]
    val receivedIds = mutable.HashSet.empty[String]
    val eventTypes = mutable.Map.empty[String, Int]
    val partitionCounts = mutable.Map.empty[Int, Int]
    val lastEventTimes = mutable.Map.empty[Int, Long]

    var duplicateIds = 0
    var invalidEvents = 0
    var outOfOrderEvents = 0

    val requiredFields = Set(
      "event_id",
      "event_type",
      "event_time_seconds",
      "event_time",
      "time_source",
      "uid",
      "campaign",
      "cost",
      "cpo",
      "conversion_id",
      "attribution"
    )

    /* Create Kafka consumer */
    val properties = new Properties()

    properties.put(
      ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
      bootstrapServers
    )

    properties.put(
      ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
      classOf[StringDeserializer].getName
    )

    properties.put(
      ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
      classOf[StringDeserializer].getName
    )

    properties.put(
      ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
      "false"
    )

    properties.put(
      ConsumerConfig.CLIENT_ID_CONFIG,
      "campaigniq-validator"
    )

    val consumer =
      new KafkaConsumer[String, String](properties)

    try {

      println("=== CampaignIQ Kafka Event Validator ===")
      println(s"Input file: $inputPath")
      println(s"Topic: $topic")
      println(s"Expected events: ${originalEvents.size}")

      /* Assign all topic partitions */
      val partitions = consumer
        .partitionsFor(topic, Duration.ofSeconds(10))
        .asScala
        .map(p => new TopicPartition(topic, p.partition()))
        .toList

      require(partitions.nonEmpty, "No partitions found")

      consumer.assign(partitions.asJava)
      consumer.seekToBeginning(partitions.asJava)

      /* Capture partition end offsets */
      val endOffsets = consumer
        .endOffsets(partitions.asJava)
        .asScala
        .toMap

      val deadline =
        System.nanoTime() + 60000000000L

      def hasRemainingRecords: Boolean = {
        partitions.exists { partition =>
          consumer.position(partition) <
            endOffsets(partition).longValue()
        }
      }

      /* Read Kafka events */
      while (
        hasRemainingRecords &&
          System.nanoTime() < deadline
      ) {

        val records =
          consumer.poll(Duration.ofMillis(500))

        records.asScala.foreach { record =>

          val partition = record.partition()
          val topicPartition =
            new TopicPartition(topic, partition)

          if (
            record.offset() <
              endOffsets(topicPartition).longValue()
          ) {

            val event = record.value()
            receivedEvents += event

            partitionCounts.update(
              partition,
              partitionCounts.getOrElse(partition, 0) + 1
            )

            try {

              val json = mapper.readTree(event)

              val fields =
                json.fieldNames().asScala.toSet

              val eventId =
                json.path("event_id").asText()

              val eventType =
                json.path("event_type").asText()

              val eventTime =
                json.path("event_time_seconds").asLong(-1)

              /* Validate event structure */
              if (
                fields != requiredFields ||
                  eventId.isEmpty ||
                  !Set("impression", "click", "conversion")
                    .contains(eventType) ||
                  !json.path("event_time_seconds")
                    .isIntegralNumber ||
                  eventTime < 0 ||
                  json.path("uid").asText("").isEmpty ||
                  json.path("campaign").asText("").isEmpty
              ) {
                invalidEvents += 1
              }

              /* Check duplicate event IDs */
              if (!receivedIds.add(eventId)) {
                duplicateIds += 1
              }

              /* Count event types */
              eventTypes.update(
                eventType,
                eventTypes.getOrElse(eventType, 0) + 1
              )

              /* Check ordering within each partition */
              lastEventTimes.get(partition).foreach { previous =>
                if (eventTime < previous) {
                  outOfOrderEvents += 1
                }
              }

              lastEventTimes.update(partition, eventTime)

            } catch {
              case scala.util.control.NonFatal(_) =>
                invalidEvents += 1
            }
          }
        }
      }

      val readCompleted = !hasRemainingRecords

      /* Compare original and received payloads */
      val actualCounts = receivedEvents.toVector
        .groupMapReduce(identity)(_ => 1)(_ + _)

      val missingEvents = expectedCounts.iterator.map {
        case (event, count) =>
          math.max(
            count - actualCounts.getOrElse(event, 0),
            0
          )
      }.sum

      val unexpectedEvents = actualCounts.iterator.map {
        case (event, count) =>
          math.max(
            count - expectedCounts.getOrElse(event, 0),
            0
          )
      }.sum

      val originalDuplicateIds =
        expectedIds.size - expectedIds.distinct.size

      /* Print validation results */
      println("\n=== Validation Summary ===")
      println(s"Expected events: ${originalEvents.size}")
      println(s"Received events: ${receivedEvents.size}")
      println(s"Unique received IDs: ${receivedIds.size}")
      println(s"Original duplicate IDs: $originalDuplicateIds")
      println(s"Received duplicate IDs: $duplicateIds")
      println(s"Missing events: $missingEvents")
      println(s"Unexpected events: $unexpectedEvents")
      println(s"Invalid events: $invalidEvents")
      println(s"Out-of-order events: $outOfOrderEvents")
      println(s"Read completed: $readCompleted")

      println("\n=== Event Type Distribution ===")

      eventTypes.toSeq.sortBy(_._1).foreach {
        case (eventType, count) =>
          println(s"$eventType: $count")
      }

      println("\n=== Partition Distribution ===")

      partitionCounts.toSeq.sortBy(_._1).foreach {
        case (partition, count) =>
          println(s"Partition $partition: $count")
      }

      /* Validate final results */
      require(
        readCompleted &&
          originalEvents.nonEmpty &&
          receivedEvents.size == originalEvents.size &&
          originalDuplicateIds == 0 &&
          duplicateIds == 0 &&
          missingEvents == 0 &&
          unexpectedEvents == 0 &&
          invalidEvents == 0 &&
          outOfOrderEvents == 0,
        "Kafka event validation failed"
      )

      println("\nAll validation checks passed.")

    } finally {

      /* Release consumer resources */
      consumer.close()
    }
  }
}
