# E02 — Design Indices and Mappings

## 1. Objective

Design and validate Elasticsearch indices and explicit field mappings for the CampaignIQ Information Retrieval extension using real Criteo event data.

## 2. Index Architecture

The proposed architecture consists of three application indices:

| Index | Purpose | Status |
|---|---|---|
| campaigniq-events | Store individual impression, click, and conversion events | Implemented and tested |
| campaigniq-streaming-metrics | Store Spark Structured Streaming window aggregations | Planned |
| campaigniq-batch-metrics | Store historical Spark SQL analysis results | Planned |

The streaming and batch metric mappings will be finalized after their actual output schemas become available.

## 3. Data Source

The event mapping is based on the JSON Lines dataset generated during A04.

- Source file: `dataset/campaign_events.jsonl`
- Original sample records: 10,000
- Total generated events: 14,132
- Impression events: 10,000
- Click events: 3,615
- Conversion events: 517
- Fields per event: 11

The sample contains real Criteo records rather than synthetic or mock records.

Event timestamps use a synthetic Unix Epoch reference to preserve the original relative event timing.

## 4. Event Mapping

The reusable mapping definition is stored in:

`elasticsearch/events_mapping.json`

| Field | Elasticsearch Type | Purpose |
|---|---|---|
| event_id | keyword | Unique event identifier |
| event_type | keyword | Impression, click, or conversion |
| event_time_seconds | long | Relative event timestamp |
| event_time | date | Searchable event timestamp |
| time_source | keyword | Timestamp origin |
| uid | keyword | User identifier |
| campaign | keyword | Campaign identifier |
| cost | double | Impression cost |
| cpo | double | Conversion cost-related value |
| conversion_id | keyword | Conversion identifier |
| attribution | integer | Attribution indicator |

### Mapping Design Decisions

- Identifiers use the keyword type to support exact matching and aggregations.
- Timestamps use date and long types to support temporal retrieval.
- Cost-related fields use double to preserve numeric precision.
- Dynamic mapping is set to strict to reject unexpected fields.
- Null values are retained in the document source but are not indexed as searchable field values under the default mapping behavior.
- Event identifiers are used as Elasticsearch document IDs to support repeatable indexing without creating additional documents for the same ID.

## 5. Index Settings

| Setting | Value |
|---|---|
| Primary shards | 1 |
| Replicas | 0 |
| Refresh interval | 1 second |
| Dynamic mapping | strict |
| Date format | strict_date_optional_time |

A single primary shard and zero replicas were selected for the local single-node development environment.

These settings are not intended as a production deployment configuration.

## 6. Index Creation

Create the events index using the reusable mapping file:

```powershell
curl.exe -X PUT "http://localhost:9200/campaigniq-events?pretty" -H "Content-Type: application/json" --data-binary "@elasticsearch/events_mapping.json"
```

The index creation response confirmed:

- acknowledged: true
- shards_acknowledged: true
- index: campaigniq-events

## 7. Index Verification

The following requests were executed successfully:

```powershell
curl.exe "http://localhost:9200/_cat/indices/campaigniq-events?v"
curl.exe "http://localhost:9200/campaigniq-events/_mapping?pretty"
curl.exe "http://localhost:9200/campaigniq-events/_settings?pretty"
curl.exe "http://localhost:9200/campaigniq-events/_count?pretty"
```

### Observed Results

| Metric | Result |
|---|---|
| Index health | Green |
| Index status | Open |
| Primary shards | 1 |
| Replicas | 0 |
| Initial document count | 0 |
| Defined fields | 11 |
| Dynamic mapping | strict |
| Initial storage size | 227 bytes |

## 8. Real Event Indexing Validation

Three real events were selected from the JSON Lines file, representing all supported event types.

Each event was indexed using its original event_id as the Elasticsearch document ID.

| Event Type | Campaign | Event Time (seconds) | Result |
|---|---|---:|---|
| Impression | 27118781 | 237 | Created |
| Click | 3858764 | 1011 | Created |
| Conversion | 14121532 | 27111 | Created |

All three indexing operations succeeded.

The document count was verified as three, and the stored document sources confirmed that nullable fields were preserved correctly.

## 9. Strict Mapping Validation

A temporary copy of a real impression event was modified by adding an undefined field named `unexpected_field`.

The indexing request was rejected with:

- HTTP status: 400
- Error type: strict_dynamic_mapping_exception

The document count remained three after the rejected request.

This confirmed that unexpected fields are rejected rather than automatically added to the mapping.

The original JSON Lines dataset was not modified.

## 10. Search and Aggregation Validation

The following queries were executed using Kibana Dev Tools.

### 10.1 Exact Campaign Search

```json
GET /campaigniq-events/_search
{
  "query": {
    "term": {
      "campaign": "27118781"
    }
  }
}
```

Result: one impression event.

### 10.2 Event Type Search

```json
GET /campaigniq-events/_search
{
  "query": {
    "term": {
      "event_type": "conversion"
    }
  }
}
```

Result: one conversion event.

### 10.3 Temporal Range Search

```json
GET /campaigniq-events/_search
{
  "query": {
    "range": {
      "event_time": {
        "gte": "1970-01-01T00:00:00Z",
        "lt": "1970-01-01T01:00:00Z"
      }
    }
  }
}
```

Result: two events, representing one impression and one click.

### 10.4 Combined Search

```json
GET /campaigniq-events/_search
{
  "query": {
    "bool": {
      "filter": [
        {
          "term": {
            "event_type": "conversion"
          }
        },
        {
          "range": {
            "cpo": {
              "gte": 0.1
            }
          }
        }
      ]
    }
  }
}
```

Result: one conversion event with a CPO value of 0.165070222582.

The filter context returned matching documents without calculating relevance scores.

### 10.5 Numeric and Categorical Aggregations

```json
GET /campaigniq-events/_search
{
  "size": 0,
  "aggs": {
    "total_cost": {
      "sum": {
        "field": "cost"
      }
    },
    "events_by_type": {
      "terms": {
        "field": "event_type"
      }
    }
  }
}
```

Observed results:

| Metric | Value |
|---|---:|
| Total cost | 0.00001 |
| Impression count | 1 |
| Click count | 1 |
| Conversion count | 1 |

The cost value represents the dataset's relative cost measure, not a verified monetary amount.

## 11. Query Execution Times

| Query | Elasticsearch Reported Time |
|---|---:|
| Exact campaign search | 1 ms |
| Event type search | 1 ms |
| Temporal range search | 1 ms |
| Combined search | 6 ms |
| Aggregations | 25 ms |

All five requests completed without timeouts or shard failures.

These measurements were obtained using only three documents and should not be interpreted as a scalability or performance benchmark.

## 12. Test Data Cleanup

The three test documents were removed using a delete-by-query request restricted to their specific document IDs.

The cleanup was confirmed by the developer, and the mapping was retrieved again to verify that all 11 field definitions remained intact.

The index was left ready for bulk indexing during E03.

## 13. Test Summary

| Test | Result |
|---|---|
| Index creation | Passed |
| Index health | Passed |
| Mapping verification | Passed |
| Settings verification | Passed |
| Real impression indexing | Passed |
| Real click indexing | Passed |
| Real conversion indexing | Passed |
| Null value handling | Passed |
| Document ID assignment | Passed |
| Unknown field rejection | Passed |
| Exact campaign retrieval | Passed |
| Event type retrieval | Passed |
| Temporal retrieval | Passed |
| Combined filtering | Passed |
| Numeric aggregation | Passed |
| Categorical aggregation | Passed |
| Test document cleanup | Confirmed |
| Mapping preservation | Passed |

## 14. Limitations

- Mapping validation was performed using three real events only.
- Full sample indexing will be performed during E03.
- Full dataset scalability has not yet been evaluated.
- Strict mapping rejects unknown fields but does not independently enforce all required fields or business validation rules.
- Streaming and batch metric mappings remain pending until their actual schemas are available.
- The current dataset does not contain natural-language documents requiring full-text analysis.
- Single-node deployment with zero replicas does not provide node-level fault tolerance.

## 15. Conclusion

The CampaignIQ events index was successfully designed, created, and validated using explicit Elasticsearch mappings.

The tests confirmed support for real event indexing, exact retrieval, temporal filtering, combined queries, and aggregations.

The existing Kafka and MongoDB infrastructure was not modified.

The events index is ready for bulk indexing.

**Task: E02 — Design Indices and Mappings**

**Status: Completed for the events index. Metric mappings remain planned for integration.**