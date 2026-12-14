# Final Demo Dataset Report

**Project:** CampaignIQ
**Date:** December 14, 2026
**Status:** Dataset Generation and Validation Completed

## 1. Objective

Prepare a real-world demonstration dataset containing exactly 90,000 events, satisfying the proposed demonstration scope of 50,000â€“100,000 events.

The final dataset supports both historical batch analytics and Kafka-based Spark Structured Streaming.

## 2. Dataset Preparation

The original Criteo Attribution Dataset contains 16,469,104 records. The existing cleaning pipeline identifies 16,469,027 valid records.

The final demonstration dataset was prepared using the following procedure:

1. Apply the existing DatasetCleaner logic.
2. Generate a deterministic candidate sample of 65,000 clean records using DatasetSampler.
3. Calculate the number of impressions, clicks, and unique conversions.
4. Identify 91,778 potential events.
5. Remove the first 1,778 impression-only records from the chronologically sorted candidate sample.
6. Export the remaining 63,222 records.
7. Apply EventTransformer to generate exactly 90,000 events.

Conversion events are deduplicated using the existing composite key consisting of conversion_id, uid, and conversion_timestamp.

## 3. Final Dataset Files

| File | Records / Events | Size (bytes) |
|---|---:|---:|
| dataset/criteo_demo.tsv | 63,222 | 12,750,649 |
| dataset/campaign_events_demo.jsonl | 90,000 | 29,227,468 |

The original development sample files remain unchanged.

The temporary candidate dataset and the full original dataset are not included in this delivery.

## 4. Event Distribution

| Event Type | Count |
|---|---:|
| Impression | 63,222 |
| Click | 23,516 |
| Conversion | 3,262 |
| **Total** | **90,000** |

## 5. Global Metrics

| Metric | Value |
|---|---:|
| Click-Through Rate (CTR) | 37.20% |
| Observed Conversion-to-Click Ratio (CVR) | 13.87% |
| First Event Time (UTC) | 1970-01-01 00:16:51 |
| Last Event Time (UTC) | 1970-03-01 17:54:24 |

CTR is calculated as clicks divided by impressions.

Observed CVR is calculated as unique conversion events divided by clicks. This is an aggregate ratio, not a verified causal click-to-conversion probability.

## 6. Validation Results

| Validation Check | Result |
|---|---:|
| Clean input records | 63,222 |
| Generated events | 90,000 |
| Exported events | 90,000 |
| Unique event IDs | 90,000 |
| Duplicate event IDs | 0 |
| Invalid events | 0 |
| Out-of-order event timestamps | 0 |

Event counts, event ID uniqueness, and chronological timestamp ordering were independently checked using PowerShell after export.

## 7. Execution Performance

| Operation | Duration |
|---|---:|
| Candidate dataset sampling | 243 seconds |
| Final event transformation | 154 seconds |

Environment:

- Apache Spark 4.0.1
- Scala 2.13.16
- Java 21
- Spark master: local[2]
- JVM maximum heap: 2 GB

## 8. Configuration Improvements

DatasetSampler now supports:

- CRITEO_SAMPLE_SIZE
- CRITEO_SAMPLE_OUTPUT_PATH

EventTransformer now supports:

- CRITEO_EVENT_INPUT_PATH
- CRITEO_EVENT_OUTPUT_PATH

Existing default paths, sample size, cleaning logic, and event schema remain unchanged.

## 9. SHA-256 Checksums

Local generated TSV:

`EFC8191B7937C9940B52E1652321444D639069FC9AAE02FAE29770943AFE16A1`

Local generated JSONL:

`0F7D6384ABA983E48F10E563EE92ABF5AF38CCB03EA93890ABAE0344FA88BB7E`

These checksums refer to the locally generated files. Git line-ending normalization may affect byte-level checksums across environments.

## 10. Usage

### Batch Processing

Input file:

`dataset/criteo_demo.tsv`

### Kafka Producer

PowerShell configuration:

```powershell
$env:CRITEO_EVENTS_PATH = "dataset/campaign_events_demo.jsonl"
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:KAFKA_TOPIC = "campaign_events"
$env:KAFKA_MAX_EVENTS = "90000"
$env:KAFKA_REPLAY_ENABLED = "true"
$env:KAFKA_EVENTS_PER_SECOND = "50"

sbt "runMain KafkaEventProducer"
```

The nominal replay duration at 50 events per second is approximately 30 minutes.

Use an appropriately initialized Kafka topic and streaming checkpoint for the integration test to avoid mixing previous development events with the final demonstration dataset.

## 11. Limitations

- The final dataset is a demonstration sample, not the complete historical dataset.
- Removing 1,778 impression-only records introduces selection bias and affects CTR and temporal distribution.
- Click timestamps use impression timestamps as a proxy.
- Event timestamps use a synthetic Unix epoch reference rather than actual calendar dates.
- Conversion deduplication follows the existing composite-key assumption.
- Chronological JSONL ordering does not guarantee global ordering across Kafka partitions.
- The exact-size adjustment and independent validation were performed manually using PowerShell.
- End-to-end replay of all 90,000 events through Kafka, Spark, MongoDB, and the dashboard remains to be verified.

## 12. Conclusion

The final demonstration dataset successfully contains exactly 90,000 events derived from real Criteo records. Both batch and streaming input files have been generated and are ready for team integration testing.
