# CampaignIQ — Elasticsearch Extension

## 1. Overview

The Elasticsearch extension integrates Information Retrieval capabilities into CampaignIQ, enabling event indexing, structured search, campaign analytics, real-time metrics, benchmark persistence, and automated campaign alerts.

The extension operates independently of the original MongoDB implementation and reuses the shared CampaignIQ data processing components.

## 2. Architecture

```text
Criteo Attribution Dataset
           |
     EventTransformer
           |
     JSONL Event Dataset
           |
           +-- Elasticsearch Bulk Indexing
           |          |
           |     Raw Event Index
           |          |
           |     Search and Kibana
           |
           +-- Spark Batch Analytics
           |          |
           |     Historical Metrics
           |     Historical Windows
           |     Historical Alerts
           |
           +-- Kafka Producer
           |          |
           |     Apache Kafka
           |          |
           |     Spark Structured Streaming
           |          |
           |     Streaming Metrics
           |          |
           |     Automatic Streaming Alerts
           |
           +-- Distinct Benchmark
                      |
                 Benchmark Counts
                 Benchmark Trials
```

## 3. Technologies

| Technology | Version |
|---|---|
| Scala | 2.13.16 |
| Apache Spark | 4.0.1 |
| Apache Kafka | 4.0.1 |
| Elasticsearch | 8.17.0 |
| Kibana | 8.17.0 |
| Java | 21 |
| sbt | 1.11.7 |

## 4. Infrastructure Setup

Start Elasticsearch and Kibana:

```powershell
docker compose -f docker-compose.ir.yml up -d
```

Verify Elasticsearch availability:

```powershell
curl.exe -sS "http://localhost:9200/_cluster/health?pretty"
```

Services:

- Elasticsearch: http://localhost:9200
- Kibana: http://localhost:5601
- Kafka: localhost:9092

## 5. Elasticsearch Indices

| Index | Mapping File |
|---|---|
| campaigniq-events | events_mapping.json |
| campaigniq-events-demo | events_mapping.json |
| campaigniq-batch-metrics | batch_metrics_mapping.json |
| campaigniq-batch-windows | batch_windows_mapping.json |
| campaigniq-streaming-metrics | streaming_metrics_mapping.json |
| campaigniq-alerts | alerts_mapping.json |
| campaigniq-benchmark-counts | benchmark_counts_mapping.json |
| campaigniq-benchmark-trials | benchmark_trials_mapping.json |

All mapping files are located in the `elasticsearch/` directory.

Create missing indices before executing the applications:

```powershell
$indices = @{
    "campaigniq-events" = "events_mapping.json"
    "campaigniq-events-demo" = "events_mapping.json"
    "campaigniq-batch-metrics" = "batch_metrics_mapping.json"
    "campaigniq-batch-windows" = "batch_windows_mapping.json"
    "campaigniq-streaming-metrics" = "streaming_metrics_mapping.json"
    "campaigniq-alerts" = "alerts_mapping.json"
    "campaigniq-benchmark-counts" = "benchmark_counts_mapping.json"
    "campaigniq-benchmark-trials" = "benchmark_trials_mapping.json"
}

foreach ($index in $indices.Keys) {
    $url = "http://localhost:9200/$index"
    $status = curl.exe -s -o NUL -w "%{http_code}" -I $url

    if ($status -eq "404") {
        $mapping = $indices[$index]

        curl.exe -sS -X PUT $url `
            -H "Content-Type: application/json" `
            --data-binary "@elasticsearch/$mapping"
    }
    elseif ($status -ne "200") {
        throw "Unable to verify index $index"
    }
}
```

## 6. Dataset

The final demonstration uses:

`dataset/campaign_events_demo.jsonl`

| Metric | Value |
|---|---:|
| Total events | 90,000 |
| Impressions | 63,222 |
| Clicks | 23,516 |
| Conversions | 3,262 |
| Campaigns | 672 |
| CTR | 37.20% |
| Observed CVR | 13.87% |

The dataset contains real events derived from the Criteo Attribution Dataset. Event timestamps are represented using a synthetic Unix epoch timeline.

## 7. Application Components

Elasticsearch-specific Scala components are located under `src/main/scala/IR/`.

| Component | Responsibility |
|---|---|
| ElasticsearchEventIndexer | Raw event bulk indexing |
| ElasticsearchEventValidator | Indexed event integrity validation |
| SparkElasticsearchSink | Reusable DataFrame persistence |
| ElasticsearchBatchAnalytics | Historical campaign and window analytics |
| ElasticsearchStreaming | Stateful streaming and automatic alerts |
| ElasticsearchBenchmarkStorage | Benchmark result persistence |
| ElasticsearchHistoricalAlerts | Historical alert evaluation |
| ElasticsearchStreamingAlerts | Streaming campaign alert evaluation |

## 8. Execution Guide

Run commands from the repository root using PowerShell.

### 8.1 Environment Configuration

```powershell
$env:ELASTICSEARCH_URL = "http://localhost:9200"
$env:CRITEO_EVENTS_PATH = "dataset/campaign_events_demo.jsonl"
$env:ELASTICSEARCH_BATCH_SIZE = "1000"
$env:SPARK_MASTER = "local[2]"
```

### 8.2 Raw Event Indexing

```powershell
$env:ELASTICSEARCH_INDEX = "campaigniq-events-demo"
$env:ELASTICSEARCH_MAX_EVENTS = "90000"

sbt "runMain ElasticsearchEventIndexer"
sbt "runMain ElasticsearchEventValidator"
```

Raw events use deterministic event IDs as Elasticsearch document identifiers.

### 8.3 Historical Analytics

```powershell
sbt "runMain ElasticsearchBatchAnalytics"
sbt "runMain ElasticsearchHistoricalAlerts"
```

Historical analytics include campaign metrics, exact distinct impression-user counts, campaign rankings, five-minute windows, and alert evaluations.

### 8.4 Kafka Streaming

Start Kafka:

```powershell
docker compose up -d kafka
```

Create a dedicated topic:

```powershell
docker exec campaigniq-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic campaign_events_ir_demo --partitions 3 --replication-factor 1
```

Configure and execute the producer:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
$env:KAFKA_TOPIC = "campaign_events_ir_demo"
$env:KAFKA_MAX_EVENTS = "90000"
$env:KAFKA_REPLAY_ENABLED = "false"

sbt "runMain KafkaEventProducer"
```

Only execute the producer against a fresh demo topic. Replaying the dataset into an existing populated topic introduces duplicate input events.

Configure and execute Spark Structured Streaming:

```powershell
$env:STREAM_SOURCE = "kafka"
$env:STREAM_DATASET_ID = (Get-FileHash "dataset/campaign_events_demo.jsonl" -Algorithm SHA256).Hash.ToLower()
$env:STREAM_CHECKPOINT_PATH = "checkpoints/ir"
$env:STREAM_AVAILABLE_NOW = "true"
$env:KAFKA_MAX_OFFSETS_PER_TRIGGER = "3000"
$env:ELASTICSEARCH_STREAMING_INDEX = "campaigniq-streaming-metrics"
$env:ELASTICSEARCH_ALERTS_INDEX = "campaigniq-alerts"

sbt "runMain ElasticsearchStreaming"
```

The streaming pipeline uses:

- Five-minute event-time windows.
- Ten-minute watermark.
- HyperLogLog++ approximate distinct counting.
- Update output mode.
- Checkpoint-based recovery.
- Deterministic document identifiers.
- Version-aware Elasticsearch writes.
- Automatic alert evaluation after non-empty micro-batches.

Preserve the checkpoint directory when restarting the same execution. Do not reuse the same dataset identity with an unrelated checkpoint or input source in the same index.

Streaming alerts can also be evaluated independently:

```powershell
sbt "runMain ElasticsearchStreamingAlerts"
```

### 8.5 Benchmark Execution

Generate benchmark results:

```powershell
sbt "runMain DistinctBenchmark dataset/campaign_events_demo.jsonl analytics-output-ir 3 0.05"
```

Persist benchmark results:

```powershell
sbt "runMain ElasticsearchBenchmarkStorage analytics-output-ir"
```

The benchmark compares exact distinct counting against HyperLogLog++ using three measured trials per algorithm.

## 9. Alert Rules

| Rule | Default Condition |
|---|---|
| low_ctr | At least 50 impressions and CTR below 25% |
| low_observed_cvr | At least 20 clicks and observed CVR below 10% |
| clicks_without_conversions | At least 10 clicks and zero conversions |

Conversion-related alerts use a seven-day conversion grace period.

Supported statuses:

- active
- clear
- pending
- insufficient_data

Alert documents are identified by dataset, source, campaign, and rule. Version-aware writes prevent older observed-through values from overwriting newer evaluations.

## 10. Search and Analytics

The `elasticsearch/queries/` directory contains 41 search and analytics examples covering:

- Exact-match search.
- Range queries.
- Boolean queries.
- Sorting and pagination.
- Campaign aggregations.
- CTR and CVR calculations.
- Unique-user estimation.
- Time-based analytics.
- Campaign alert queries.

Execute the query validation script:

```powershell
powershell -ExecutionPolicy Bypass -File elasticsearch/tests/Test-ElasticsearchQueries.ps1
```

## 11. Kibana Dashboard

Import the dashboard:

```powershell
curl.exe -sS -X POST "http://localhost:5601/api/saved_objects/_import?overwrite=true" -H "kbn-xsrf: true" -F "file=@elasticsearch/dashboards/campaigniq_dashboard.ndjson"
```

Open Kibana at:

http://localhost:5601

Navigate to the CampaignIQ - Campaign Performance Analytics dashboard.

The dashboard contains 12 visualization panels and supports campaign filtering. It uses the final raw event index rather than the Spark metrics indices.

## 12. Validation Results

| Validation | Result |
|---|---:|
| Raw events indexed | 90,000 |
| Raw events matched | 90,000 |
| Raw event content mismatches | 0 |
| Search queries passed | 41/41 |
| Historical campaign records | 672 |
| Historical windows | 64,024 |
| Streaming windows | 64,024 |
| Window count and cost mismatches | 0 |
| Benchmark count records | 672 |
| Benchmark trial records | 6 |
| Historical alert evaluations | 2,016 |
| Streaming alert evaluations | 2,016 |
| Alert status and event-count mismatches | 0 |

Checkpoint restart tests preserved document counts.

## 13. Known Limitations

- Elasticsearch runs as a single-node development deployment with security disabled.
- Synthetic timestamps do not represent actual calendar dates.
- Observed CVR is a descriptive metric rather than a causal attribution measurement.
- Approximate distinct counting introduces estimation error.
- JVM heap measurements do not isolate the memory consumed by individual algorithms.
- Automatic streaming alert evaluation was validated using the development dataset.
- Alert evaluation after every non-empty micro-batch adds processing overhead.
- Concurrent writers and crash recovery during Elasticsearch writes were not fully tested.
- The implementation does not claim unconditional end-to-end exactly-once delivery.

## 14. Detailed Documentation

The `docs/` directory contains implementation reports for the Elasticsearch development stages, integration tests, and final documentation.

The original MongoDB-based Big Data pipeline remains independent of this extension.