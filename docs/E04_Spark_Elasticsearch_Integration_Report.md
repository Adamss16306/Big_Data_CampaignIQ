# E04 — Spark and Elasticsearch Integration Report

## 1. Objective

Integrate Apache Spark Batch Analytics and Structured Streaming with Elasticsearch as an independent Information Retrieval extension of the CampaignIQ project.

The existing MongoDB integration remains unchanged.

## 2. Architecture

The Elasticsearch extension supports three data processing paths:

- Raw Events: Criteo Dataset → Elasticsearch Event Indexer → Elasticsearch.
- Batch Analytics: Criteo Dataset → Spark SQL → Elasticsearch.
- Streaming Analytics: Criteo Dataset → Kafka → Spark Structured Streaming → Elasticsearch.

The implementation reuses the existing CampaignIQ validation, aggregation, and analytical logic.

## 3. Implementation

| Component | Responsibility |
|---|---|
| ElasticsearchBatchAnalytics | Executes historical campaign and window analytics. |
| ElasticsearchStreaming | Processes streaming events from Kafka or files. |
| SparkElasticsearchSink | Writes Spark DataFrames using the Elasticsearch Bulk API. |
| ElasticsearchEventIndexer | Indexes raw campaign events. |
| ElasticsearchEventValidator | Validates indexed documents against the source dataset. |
| ElasticsearchSinkReplayTest | Tests replay protection and version-controlled updates. |

The Elasticsearch-specific Scala files are organized under `src/main/scala/IR`, while the replay integration test is located under `src/test/scala/IR`.

## 4. Elasticsearch Indices

| Index | Document Count |
|---|---:|
| campaigniq-events | 14,132 |
| campaigniq-events-demo | 90,000 |
| campaigniq-batch-metrics | 672 |
| campaigniq-batch-windows | 64,024 |
| campaigniq-streaming-metrics | 74,438 |
| campaigniq-sink-test | 1 |
| Total | 243,267 |

All six indices reported green health status.

The streaming index contains 64,024 final dataset documents and 10,414 development test documents. These datasets are distinguished using the `dataset_id` field.

## 5. Batch Analytics Integration

Spark SQL and DataFrame operations calculate historical campaign metrics and five-minute window metrics.

The batch implementation uses exact distinct user counting and a SHA-256 dataset fingerprint to identify the input dataset.

### Results

| Metric | Value |
|---|---:|
| Input events | 90,000 |
| Campaigns | 672 |
| Campaign windows | 64,024 |
| Impressions | 63,222 |
| Clicks | 23,516 |
| Conversions | 3,262 |
| Total cost | 18.6396846668 |
| Execution time | 57 seconds |

## 6. Structured Streaming Integration

The streaming implementation supports Kafka and file-based sources.

Configuration:

- Window duration: 5 minutes.
- Watermark duration: 10 minutes.
- Approximate distinct counting: HyperLogLog++.
- Relative standard deviation: 0.05.
- Output mode: Update.
- Elasticsearch bulk batch size: 1,000.
- Kafka partitions: 3.
- Kafka maximum offsets per trigger: 3,000.
- Spark master: local[2].
- Trigger used for integration testing: AvailableNow.

The streaming pipeline uses independent checkpoints to avoid interfering with the existing MongoDB pipeline.

## 7. Elasticsearch Sink Reliability

The reusable Elasticsearch sink implements:

- Deterministic document identifiers based on metric identity fields.
- Bulk indexing.
- External versioning based on Spark micro-batch identifiers.
- Protection against stale micro-batch updates.
- Bulk response validation.
- Index refresh after successful writes.

These mechanisms support idempotent writes when identical micro-batches are replayed.

## 8. Integration Test Results

### 8.1 Kafka Producer

| Metric | Result |
|---|---:|
| Submitted events | 90,000 |
| Successful events | 90,000 |
| Failed events | 0 |
| Publishing duration | 2.75 seconds |
| Throughput | 32,739.18 events/sec |
| Total Kafka end offsets | 90,000 |

Replay throttling was disabled for this integration test.

### 8.2 Batch and Streaming Comparison

| Metric | Batch | Streaming |
|---|---:|---:|
| Campaign windows | 64,024 | 64,024 |
| Impressions | 63,222 | 63,222 |
| Clicks | 23,516 | 23,516 |
| Conversions | 3,262 | 3,262 |
| Total events | 90,000 | 90,000 |
| Total cost | 18.6396846668 | 18.6396846668 |

The streaming execution completed in 205 seconds across 32 micro-batches, including the final empty micro-batch.

Aggregate event counts and window counts matched the batch reference. The negligible cost difference resulted from floating-point arithmetic.

### 8.3 Checkpoint Recovery

The Kafka streaming application was restarted using its existing checkpoint.

- Restart execution time: 20 seconds.
- New micro-batches processed: 0.
- Document count before restart: 64,024.
- Document count after restart: 64,024.

Result: PASSED.

### 8.4 Raw Event Indexing

| Metric | Result |
|---|---:|
| Submitted events | 90,000 |
| Successful events | 90,000 |
| Failed events | 0 |
| Bulk batches | 90 |
| Indexing duration | 5.55 seconds |
| Indexing throughput | 16,202.94 events/sec |

### 8.5 Raw Event Validation

| Validation | Result |
|---|---:|
| Expected events | 90,000 |
| Unique source IDs | 90,000 |
| Matched documents | 90,000 |
| Missing documents | 0 |
| Unexpected documents | 0 |
| Duplicate source IDs | 0 |
| Content mismatches | 0 |
| Validation duration | 8.41 seconds |

Result: PASSED.

### 8.6 Sink Replay Protection

| Test | Result |
|---|---|
| Initial micro-batch | PASSED |
| Identical micro-batch replay | PASSED |
| Newer micro-batch update | PASSED |
| Stale micro-batch protection | PASSED |

All four tests completed successfully in 30 seconds.

The replay test uses synthetic test fixtures in a dedicated test index. These fixtures are not part of the project dataset.

## 9. Execution Commands

Start the Elasticsearch infrastructure:

```powershell
docker compose -f docker-compose.ir.yml up -d
```

Run batch analytics:

```powershell
sbt "runMain ElasticsearchBatchAnalytics"
```

Run structured streaming:

```powershell
sbt "runMain ElasticsearchStreaming"
```

Run raw event indexing:

```powershell
sbt "runMain ElasticsearchEventIndexer"
```

Validate indexed events:

```powershell
sbt "runMain ElasticsearchEventValidator"
```

Run sink replay tests:

```powershell
sbt "Test / runMain ElasticsearchSinkReplayTest"
```

The appropriate indices, mappings, environment variables, dataset paths, Kafka topic, and checkpoint paths must be configured before execution.

The replay test requires an empty `campaigniq-sink-test` index initialized with the streaming metrics mapping.

## 10. Limitations

- Aggregate totals and window counts were validated, but individual window-by-window equality was not exhaustively tested.
- Normal checkpoint recovery was tested; forced crash recovery was not tested.
- Replay protection does not establish an unconditional end-to-end exactly-once guarantee.
- The same dataset identity must not be reused with independent checkpoints targeting the same streaming index.
- Kafka does not guarantee global ordering across partitions. Other ingestion patterns may produce late events affected by the watermark.
- Elasticsearch uses a single-node development configuration without replica shards.
- Reported throughput represents local integration testing rather than production benchmarking.
- Criteo timestamps are relative timestamps represented using a synthetic Unix epoch.

## 11. Conclusion

The Spark and Elasticsearch integration successfully processed and indexed the final 90,000-event CampaignIQ dataset.

Batch analytics, Kafka-based structured streaming, raw event indexing, document validation, checkpoint recovery, and sink replay protection passed their planned integration tests.

The Elasticsearch extension operates independently of the original MongoDB implementation.