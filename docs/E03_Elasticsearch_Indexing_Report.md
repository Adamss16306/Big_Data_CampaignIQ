# E03 — Elasticsearch Event Indexing Report

**Project:** CampaignIQ  
**Extension:** Information Retrieval (IR)  
**Branch:** Adam-IR  
**Date:** December 6, 2026  
**Status:** Completed

## 1. Objective

Implement a Scala-based indexing pipeline that loads real CampaignIQ events from a JSONL file into Elasticsearch using the Bulk API.

The implementation must preserve event identifiers, document contents, and the strict index mapping established in E02.

This extension operates independently of the MongoDB infrastructure used by the Big Data team.

## 2. Environment

| Component | Version / Configuration |
|---|---|
| Java | 21.0.12.1 |
| Scala | 2.13.16 |
| sbt | 1.11.7 |
| Elasticsearch | 8.17.0 |
| Elasticsearch URL | http://localhost:9200 |
| Index | campaigniq-events |
| Input file | dataset/campaign_events.jsonl |
| Batch size | 1,000 |
| HTTP client | Java HttpClient |
| JSON processing | Jackson ObjectMapper |

## 3. Implementation

Two Scala applications were implemented:

- `src/main/scala/ElasticsearchEventIndexer.scala`
- `src/main/scala/ElasticsearchEventValidator.scala`

### 3.1 Event Indexer

The indexer performs the following operations:

1. Loads the indexing configuration.
2. Verifies that the target index exists.
3. Reads the JSONL source file incrementally.
4. Groups events into configurable batches.
5. Extracts the unique event identifier from each event.
6. Constructs NDJSON requests for the Elasticsearch Bulk API.
7. Uses `event_id` as the Elasticsearch document `_id`.
8. Checks individual bulk operation results.
9. Refreshes the index after indexing.
10. Verifies the final document count and reports performance statistics.

Using deterministic document identifiers prevents repeated indexing of the same event from creating additional documents.

### 3.2 Event Validator

The validator retrieves indexed documents using the Elasticsearch Multi-Get API (`_mget`).

Each retrieved document is compared with its corresponding original JSON event.

The validation checks include:

- Document existence.
- Document identifier consistency.
- Complete JSON content equality.
- Duplicate source identifiers.
- Missing documents.
- Unexpected documents.
- Total document count consistency.

JSON objects are compared structurally rather than as raw text, allowing differences in whitespace and field ordering.

## 4. Indexing Architecture

```text
Criteo Dataset
      |
      v
Dataset Cleaning and Sampling
      |
      v
EventTransformer
      |
      v
campaign_events.jsonl
      |
      v
ElasticsearchEventIndexer
      |
      | Bulk API
      v
campaigniq-events
      |
      +----> Kibana Dev Tools
      |
      +----> ElasticsearchEventValidator
```

## 5. Configuration

The indexer supports the following environment variables:

| Variable | Default |
|---|---|
| CRITEO_EVENTS_PATH | dataset/campaign_events.jsonl |
| ELASTICSEARCH_URL | http://localhost:9200 |
| ELASTICSEARCH_INDEX | campaigniq-events |
| ELASTICSEARCH_BATCH_SIZE | 1000 |
| ELASTICSEARCH_MAX_EVENTS | 2147483647 |

The validator additionally supports:

| Variable | Default |
|---|---|
| ELASTICSEARCH_VALIDATION_BATCH_SIZE | 1000 |

## 6. Indexing Tests

### T01 — Initial Indexing

Indexed the first 100 events into an empty index.

### T02 — Re-indexing

Indexed the same 100 events again to verify that deterministic document identifiers prevent duplicate documents.

### T03 — Full Sample Indexing

Indexed all 14,132 events, including the 100 previously indexed events.

| Metric | T01 | T02 | T03 |
|---|---:|---:|---:|
| Submitted events | 100 | 100 | 14,132 |
| Successful events | 100 | 100 | 14,132 |
| Failed events | 0 | 0 | 0 |
| Created documents | 100 | 0 | 14,032 |
| Updated documents | 0 | 100 | 100 |
| Initial document count | 0 | 100 | 100 |
| Final document count | 100 | 100 | 14,132 |
| Total batches | 1 | 1 | 15 |
| Execution time (seconds) | 0.34 | 0.31 | 1.89 |
| Throughput (events/sec) | 292.49 | 326.33 | 7,481.64 |
| Result | PASS | PASS | PASS |

An independent Elasticsearch Count API request confirmed that the final index contained exactly 14,132 documents with no shard failures.

## 7. T04 — Indexed Data Verification

Elasticsearch queries were executed through Kibana Dev Tools.

### 7.1 Event Distribution

| Event type | Expected | Actual |
|---|---:|---:|
| Impression | 10,000 | 10,000 |
| Click | 3,615 | 3,615 |
| Conversion | 517 | 517 |
| Total | 14,132 | 14,132 |

The aggregation completed successfully without shard failures or timeouts.

### 7.2 Timestamp Range

| Metric | Expected and actual |
|---|---|
| Earliest event | 1970-01-01T00:03:57.000Z |
| Latest event | 1970-03-01T17:54:24.000Z |

The timestamps use a synthetic Unix Epoch reference derived from the relative timestamps in the Criteo dataset. They do not represent the original calendar dates of the advertising events.

### 7.3 Required Fields

The following fields were checked for missing indexed values:

- event_id
- event_type
- event_time
- uid
- campaign

Documents missing one or more checked fields: **0**

Result: **PASS**

## 8. T05 — Source Data Validation

The Scala validator compared every indexed document with its original JSONL event.

| Metric | Result |
|---|---:|
| Total batches | 15 |
| Expected events | 14,132 |
| Unique source IDs | 14,132 |
| Indexed documents | 14,132 |
| Matched documents | 14,132 |
| Missing documents | 0 |
| Unexpected documents | 0 |
| Duplicate source IDs | 0 |
| Content mismatches | 0 |
| Validation time | 1.60 seconds |

All validation checks passed.

The results confirm complete structural JSON content equality between the tested source events and their corresponding indexed documents.

## 9. T06 — Performance Results

The full sample indexing operation achieved:

- Indexing throughput: 7,481.64 events per second.
- Indexing execution time: 1.89 seconds.
- Validation execution time: 1.60 seconds.
- Successful indexing rate: 100%.
- Document content matching rate: 100%.

The indexing execution time includes the final index refresh but excludes sbt startup and the initial and final document count requests.

These measurements represent observed local execution performance rather than a controlled scalability benchmark.

## 10. Execution Instructions

### Start Elasticsearch and Kibana

```powershell
docker compose -f docker-compose.ir.yml up -d
```

### Compile

```powershell
sbt compile
```

### Index the complete sample

```powershell
Remove-Item Env:ELASTICSEARCH_MAX_EVENTS -ErrorAction SilentlyContinue

sbt "runMain ElasticsearchEventIndexer"
```

### Validate indexed documents

```powershell
sbt "runMain ElasticsearchEventValidator"
```

### Verify document count

```powershell
curl.exe "http://localhost:9200/campaigniq-events/_count?pretty"
```

Expected document count for the shared sample: 14,132.

### Access Kibana

http://localhost:5601/app/dev_tools#/console

## 11. Limitations

- Testing was performed using the shared real-data sample rather than the complete Criteo dataset.
- Full-scale indexing performance has not been evaluated.
- Indexing uses sequential bulk requests without application-level automatic retries.
- The validator retains all source identifiers in memory to detect duplicates.
- Validation assumes that no concurrent writes modify the target index.
- Unexpected document calculations assume unique source event identifiers.
- Re-indexing preserves document identity and content but may update Elasticsearch internal version metadata.
- Elasticsearch security is disabled in the local development environment.
- Spark streaming and historical metric integration are outside the scope of E03.

## 12. Conclusion

The Elasticsearch indexing pipeline was successfully implemented and tested using 14,132 real CampaignIQ events.

All indexing operations succeeded, repeated indexing did not introduce duplicate documents, and every indexed document matched its corresponding source event.

The populated `campaigniq-events` index is ready for subsequent search and analytics development.

The existing Big Data MongoDB infrastructure remains independent of this IR extension.

**E03 Status: Completed.**