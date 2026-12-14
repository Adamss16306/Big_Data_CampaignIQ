# A09 — Test Producer and Replay

## 1. Objective

Validate the reliability, throughput, and data integrity of the CampaignIQ Kafka producer and configurable event replay mechanism using real Criteo events.

## 2. Testing Environment

- Operating System: Windows
- Java: 21.0.12.1
- Scala: 2.13.16
- sbt: 1.11.7
- Apache Kafka: 4.0.1
- Kafka Partitions: 3
- Replication Factor: 1
- Execution Date: December 5, 2026

## 3. Test Dataset

The tests used the JSONL event file generated from the shared 10,000-record clean Criteo sample.

Input file: `dataset/campaign_events.jsonl`

| Event Type | Count |
|---|---:|
| Impression | 10,000 |
| Click | 3,615 |
| Conversion | 517 |
| Total | 14,132 |

All events were derived from real historical Criteo data.

## 4. Test Isolation

Separate Kafka topics were used to prevent interference with the main `campaign_events` topic.

| Test | Kafka Topic |
|---|---|
| T01 | campaign_events_test_20 |
| T02 | campaign_events_test_35 |
| T03 | campaign_events_test |
| T04 | campaign_events_test_full |
| T05 | campaign_events_test_full |

T03 reused the successful optimized replay test conducted during A08.

## 5. Replay Performance Tests

| Metric | T01 | T02 | T03 | T04 |
|---|---:|---:|---:|---:|
| Target Rate (events/sec) | 20 | 35 | 50 | 50 |
| Submitted Events | 500 | 500 | 500 | 14,132 |
| Successful Events | 500 | 500 | 500 | 14,132 |
| Failed Events | 0 | 0 | 0 | 0 |
| Duration (seconds) | 24.99 | 14.30 | 10.25 | 282.70 |
| Actual Throughput | 20.00 | 34.96 | 48.76 | 49.99 |
| Target Rate Achievement | 100.00% | 99.89% | 97.52% | 99.98% |
| Status | PASS | PASS | PASS | PASS |

The percentages are calculated using the reported throughput values.

The producer successfully published all submitted events at each tested replay rate.

## 6. Kafka Offset Verification

| Partition | T01 | T02 | T03 | T04 |
|---|---:|---:|---:|---:|
| Partition 0 | 248 | 174 | 90 | 4,455 |
| Partition 1 | 168 | 174 | 366 | 5,306 |
| Partition 2 | 84 | 152 | 44 | 4,371 |
| Total | 500 | 500 | 500 | 14,132 |

The observed end offsets matched the number of successfully published events in each test topic.

## 7. Full Sample Replay

The complete event sample was replayed at a target rate of 50 events per second.

Results:

- Submitted events: 14,132
- Successful events: 14,132
- Failed events: 0
- Duration: 282.70 seconds
- Average throughput: 49.99 events/sec
- Publishing success rate: 100%

The producer maintained an average throughput close to the configured target over the full sample replay.

## 8. Data Integrity Validator

Implementation file:

`src/main/scala/KafkaEventValidator.scala`

A Scala-based Kafka consumer was implemented to validate the published events against the original JSONL file.

The validator performs the following checks:

- Complete reading of the captured Kafka offset range.
- Expected and received event counts.
- Original and received event ID uniqueness.
- Missing and unexpected events.
- Exact payload comparison, including multiplicity.
- Required JSON field structure and selected field values.
- Event type distribution.
- Event-time ordering within individual Kafka partitions.

The validator does not modify or delete Kafka messages.

## 9. Data Integrity Results

| Validation Metric | Result |
|---|---:|
| Expected Events | 14,132 |
| Received Events | 14,132 |
| Unique Received IDs | 14,132 |
| Original Duplicate IDs | 0 |
| Received Duplicate IDs | 0 |
| Missing Events | 0 |
| Unexpected Events | 0 |
| Invalid Events | 0 |
| Out-of-Order Events | 0 |
| Read Completed | true |
| Overall Status | PASS |

### Event Type Distribution

| Event Type | Received Count |
|---|---:|
| Impression | 10,000 |
| Click | 3,615 |
| Conversion | 517 |
| Total | 14,132 |

### Partition Distribution

| Partition | Received Events |
|---|---:|
| Partition 0 | 4,455 |
| Partition 1 | 5,306 |
| Partition 2 | 4,371 |
| Total | 14,132 |

All validation checks passed.

## 10. Reproducing the Full Sample Test

Use a fresh, empty test topic before publishing.

```powershell
$env:KAFKA_TOPIC = "campaign_events_test_full"
$env:KAFKA_REPLAY_ENABLED = "true"
$env:KAFKA_EVENTS_PER_SECOND = "50"
$env:KAFKA_MAX_EVENTS = "14132"

sbt "runMain KafkaEventProducer"
```

Verify Kafka offsets:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:29092 --topic campaign_events_test_full
```

Run the data integrity validator:

```powershell
sbt "runMain KafkaEventValidator"
```

The validator expects the complete input file to have been published to the selected topic.

## 11. Limitations

- Tests were conducted using the shared development sample rather than the complete Criteo dataset.
- Reported throughput represents average throughput, not instantaneous publishing rate.
- Global event ordering across Kafka partitions is not guaranteed.
- The validator loads event payloads into memory and is intended for bounded validation workloads.
- JSON structure checks do not constitute comprehensive semantic schema validation.
- Repeated producer executions can introduce duplicate events.
- Broker failure recovery and multi-broker fault tolerance were not tested.
- Spark Structured Streaming integration, watermark behavior, and MongoDB persistence require separate integration tests.

## 12. Conclusion

All five producer and replay tests passed successfully.

The Kafka producer demonstrated reliable publishing at configurable rates of 20, 35, and 50 events per second.

The complete 14,132-event development sample was published at an average throughput of 49.99 events per second, with zero publishing failures.

Data integrity validation confirmed that all received event payloads matched the original JSONL file, with no missing, unexpected, duplicate, or invalid events detected.

The Kafka ingestion component is ready for integration testing with Spark Structured Streaming.