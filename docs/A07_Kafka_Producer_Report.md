# A07 — Implement Scala Kafka Producer

## 1. Objective

Implement a Scala Kafka producer that reads real CampaignIQ JSON events and publishes them to the campaign_events Kafka topic.

## 2. Implementation Files

- `src/main/scala/KafkaEventProducer.scala`
- `build.sbt`

## 3. Dependencies

| Component | Version |
|---|---|
| Scala | 2.13.16 |
| Kafka Clients | 4.0.1 |
| Kafka Broker | 4.0.1 |

## 4. Producer Configuration

| Configuration | Value |
|---|---|
| Bootstrap Servers | localhost:9092 |
| Topic | campaign_events |
| Key Serializer | StringSerializer |
| Value Serializer | StringSerializer |
| Acknowledgments | all |
| Idempotence | true |
| Compression | lz4 |
| Client ID | campaigniq-producer |
| Message Key | null |

## 5. Implementation Design

The producer:

- Reads JSONL events line by line without loading the entire file into memory.
- Skips empty lines.
- Supports configurable input paths, bootstrap servers, topic names, and event limits.
- Publishes events asynchronously using Kafka callbacks.
- Tracks submitted, successful, and failed events.
- Flushes pending messages before reporting results.
- Closes producer resources after execution.
- Reports execution duration and publishing throughput.

## 6. Environment Variables

| Variable | Default Value |
|---|---|
| CRITEO_EVENTS_PATH | dataset/campaign_events.jsonl |
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 |
| KAFKA_TOPIC | campaign_events |
| KAFKA_MAX_EVENTS | Int.MaxValue |

## 7. Running the Producer

Start the infrastructure and ensure the Kafka topic exists using the A05 and A06 instructions.

Compile:

```powershell
sbt compile
```

Publish a limited number of events:

```powershell
$env:KAFKA_MAX_EVENTS = "100"
sbt "runMain KafkaEventProducer"
```

Remove the temporary event limit:

```powershell
Remove-Item Env:KAFKA_MAX_EVENTS -ErrorAction SilentlyContinue
```

## 8. Initial Test Results

Execution date: December 5, 2026.

| Metric | Result |
|---|---:|
| Submitted Events | 100 |
| Successful Events | 100 |
| Failed Events | 0 |
| Success Rate | 100% |
| Publishing Duration | 0.72 seconds |
| Publishing Throughput | 138.02 events/sec |

All 100 events were successfully acknowledged by Kafka.

## 9. Kafka Offset Verification

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:29092 --topic campaign_events
```

Observed results:

| Partition | End Offset |
|---|---:|
| 0 | 94 |
| 1 | 0 |
| 2 | 6 |
| Total | 100 |

The observed end offsets are consistent with the 100 successfully published events in the initially empty topic.

Uneven partition distribution is expected for a small publishing test using null message keys and Kafka's batching-oriented partition selection.

## 10. Consumer Validation

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic campaign_events --from-beginning --max-messages 5 --timeout-ms 10000
```

Observed result:

```text
Processed a total of 5 messages
```

The five consumed messages contained all 11 expected event fields.

The inspected messages preserved event identifiers, impression and click event types, timestamps, campaign identifiers, user identifiers, and nullable fields.

## 11. Limitations

- The initial publishing test used only 100 real events.
- The reported throughput is an initial observation, not a formal performance benchmark.
- Only five consumed messages were inspected.
- Conversion event delivery was not independently verified in this consumer sample.
- Global ordering across Kafka partitions is not guaranteed.
- Producer idempotence does not prevent duplicate events across separate program executions.
- Controlled replay timing is not implemented yet.
- Spark Structured Streaming integration remains pending.

## 12. Conclusion

The Scala Kafka producer was successfully implemented and validated using real CampaignIQ events. The producer is ready for configurable event replay implementation in A08.