import org.apache.kafka.clients.producer._
import org.apache.kafka.common.serialization.StringSerializer

import java.util.Properties
import java.util.concurrent.atomic.AtomicLong
import scala.io.Source
import scala.util.Using

object KafkaEventProducer {

  def main(args: Array[String]): Unit = {

    /* Load producer configuration */

    val inputPath = args.headOption
      .orElse(sys.env.get("CRITEO_EVENTS_PATH"))
      .getOrElse("dataset/campaign_events_demo.jsonl")

    val bootstrapServers = sys.env.getOrElse(
      "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )

    val topic = sys.env.getOrElse(
      "KAFKA_TOPIC", "campaign_events"
    )

    val maxEvents = sys.env.getOrElse(
      "KAFKA_MAX_EVENTS", Int.MaxValue.toString
    ).toInt

    require(maxEvents > 0, "KAFKA_MAX_EVENTS must be positive")

    /* Load replay configuration */

    val replayEnabled = sys.env.getOrElse(
      "KAFKA_REPLAY_ENABLED", "false"
    ).toBoolean

    val eventsPerSecond = sys.env.getOrElse(
      "KAFKA_EVENTS_PER_SECOND", "50"
    ).toInt

    require(
      eventsPerSecond > 0,
      "KAFKA_EVENTS_PER_SECOND must be positive"
    )

    val replayIntervalNanos =
      1000000000L / eventsPerSecond

    /* Create Kafka producer */

    val producer = createProducer(bootstrapServers)

    val sentEvents = new AtomicLong(0)
    val successfulEvents = new AtomicLong(0)
    val failedEvents = new AtomicLong(0)

    val startTime = System.nanoTime()

    println("=== CampaignIQ Kafka Producer ===")
    println(s"Input file: $inputPath")
    println(s"Bootstrap servers: $bootstrapServers")
    println(s"Topic: $topic")
    println(s"Replay enabled: $replayEnabled")

    if (replayEnabled) {
      println(s"Target rate: $eventsPerSecond events/sec")
    }

    try {

      /* Read and publish JSON events */

      Using.resource(Source.fromFile(inputPath, "UTF-8")) { source =>

        /* Validate replay input */

        val events = source.getLines()
          .filter(_.trim.nonEmpty)
          .take(maxEvents)

        require(
          events.hasNext,
          s"Input file contains no non-empty events: $inputPath"
        )

        /* Initialize replay timing */

        var nextSendTime = System.nanoTime()

        events.foreach { event =>
            /* Control event publishing rate */

            if (replayEnabled) {

              var remainingNanos =
                nextSendTime - System.nanoTime()

              while (remainingNanos > 0) {

                java.util.concurrent.locks.LockSupport
                  .parkNanos(remainingNanos)

                remainingNanos =
                  nextSendTime - System.nanoTime()
              }

              nextSendTime += replayIntervalNanos
            }

            val record = new ProducerRecord[String, String](
              topic,
              event
            )

            producer.send(record, new Callback {

              override def onCompletion(
                                         metadata: RecordMetadata,
                                         exception: Exception
                                       ): Unit = {

                if (exception == null) {
                  successfulEvents.incrementAndGet()
                } else {
                  failedEvents.incrementAndGet()
                  System.err.println(
                    s"Failed to send event: ${exception.getMessage}"
                  )
                }
              }
            })

            val count = sentEvents.incrementAndGet()

            if (count % 1000 == 0) {
              println(s"Submitted events: $count")
            }
          }
      }

      /* Wait for pending messages */

      producer.flush()

      val durationSeconds =
        (System.nanoTime() - startTime) / 1e9

      /* Print publishing summary */

      println("\n=== Producer Summary ===")
      println(s"Submitted events: ${sentEvents.get()}")
      println(s"Successful events: ${successfulEvents.get()}")
      println(s"Failed events: ${failedEvents.get()}")
      println(f"Duration: $durationSeconds%.2f seconds")

      if (durationSeconds > 0) {
        val throughput =
          successfulEvents.get() / durationSeconds

        println(f"Throughput: $throughput%.2f events/sec")
      }

      require(
        failedEvents.get() == 0 &&
          sentEvents.get() == successfulEvents.get(),
        "Kafka publishing validation failed"
      )

      println("Publishing completed successfully.")

    } finally {

      /* Release producer resources */

      producer.close()
    }
  }

  def createProducer(
                      bootstrapServers: String
                    ): KafkaProducer[String, String] = {

    val properties = new Properties()

    properties.put(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      bootstrapServers
    )

    properties.put(
      ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    properties.put(
      ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
      classOf[StringSerializer].getName
    )

    properties.put(
      ProducerConfig.ACKS_CONFIG, "all"
    )

    properties.put(
      ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true"
    )

    properties.put(
      ProducerConfig.CLIENT_ID_CONFIG,
      "campaigniq-producer"
    )

    properties.put(
      ProducerConfig.COMPRESSION_TYPE_CONFIG,
      "lz4"
    )

    new KafkaProducer[String, String](properties)
  }
}