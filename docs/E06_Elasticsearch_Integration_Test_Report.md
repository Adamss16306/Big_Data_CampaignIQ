# E06 — Elasticsearch Integration Test Report

## 1. Objective

Validate the CampaignIQ Elasticsearch extension using the final 90,000-event dataset, including search queries, campaign analytics, Spark integration, probabilistic counting accuracy, and Kibana dashboard functionality.

## 2. Test Environment

- Elasticsearch 8.17.0
- Kibana 8.17.0
- Apache Spark 4.0.1
- Apache Kafka 4.0.1
- Scala 2.13.16
- Docker
- Windows PowerShell

## 3. Final Dataset

| Metric | Value |
|---|---:|
| Total events | 90,000 |
| Impressions | 63,222 |
| Clicks | 23,516 |
| Conversions | 3,262 |
| Campaigns | 672 |
| Exact unique users | 62,378 |
| Global CTR | 37.1959% |
| Observed CVR | 13.8714% |
| Total relative cost | 18.6397 |

The final dataset was indexed into `campaigniq-events-demo`, independently of the development dataset.

## 4. Integration Validation

| Test | Result |
|---|---|
| Raw event indexing | PASS |
| Indexed document content validation | PASS |
| Spark batch integration | PASS |
| File-based structured streaming | PASS |
| Kafka-based structured streaming | PASS |
| Checkpoint recovery | PASS |
| Micro-batch replay protection | PASS |

All 90,000 indexed event documents matched their source records, with no missing documents, unexpected documents, duplicate source IDs, or content mismatches.

## 5. Search Query Validation

All nine HTTP query files were updated to target the final dataset.

The automated PowerShell test executed 41 Elasticsearch queries covering:

- Exact-match searches
- Range queries
- Boolean queries
- Sorting and pagination
- Campaign aggregations
- CTR and CVR calculations
- Unique-user estimation
- Time-based analytics
- Query-based campaign alerts

**Results:** 41 passed, 0 failed.

The automated test verifies successful query execution and checks for timeouts and shard failures. Selected query results were additionally validated against expected values.

## 6. Campaign Analytics Validation

Global Elasticsearch aggregations matched the Spark batch results for event counts and total relative cost, allowing for floating-point rounding.

The campaign-level comparison covered all 672 campaigns, with no reported mismatches in impression counts, click counts, conversion counts, or total cost.

## 7. Batch vs Streaming Window Comparison

Historical batch metrics and structured streaming metrics were compared using campaign IDs and five-minute window boundaries.

| Metric | Result |
|---|---:|
| Batch windows | 64,024 |
| Streaming windows | 64,024 |
| Matched windows | 64,024 |
| Missing windows | 0 |
| Unexpected windows | 0 |
| Metric mismatches | 0 |
| Validation duration | 64.13 seconds |

The comparison validated impressions, clicks, conversions, and total cost for every window.

## 8. Elasticsearch Cardinality Accuracy

Exact unique-user counting was performed using composite aggregation pagination.

The exact number of unique users was 62,378.

| Precision threshold | Estimate | Absolute error | Relative error |
|---|---:|---:|---:|
| Default | 63,466 | 1,088 | 1.7442% |
| 100 | 62,364 | 14 | 0.0224% |
| 1,000 | 63,377 | 999 | 1.6015% |
| 3,000 | 63,466 | 1,088 | 1.7442% |
| 10,000 | 62,537 | 159 | 0.2549% |
| 40,000 | 62,402 | 24 | 0.0385% |

The combined Elasticsearch execution time for the six cardinality aggregations was 191 ms.

The precision threshold of 100 produced the lowest observed error in this experiment. However, this does not establish that lower precision generally produces more accurate estimates.

## 9. Spark HyperLogLog Accuracy

Spark approximate distinct counting was compared against exact batch distinct counting for impression users across all 64,024 windows.

| Metric | Result |
|---|---:|
| Total windows | 64,024 |
| Exact matches | 64,021 |
| Overestimated windows | 0 |
| Underestimated windows | 3 |
| Exact match rate | 99.9953% |
| Zero-user windows | 2,833 |
| Invalid zero-user estimates | 0 |
| Mean absolute error | 0.00004686 |
| Mean relative error | 0.002451% |
| Maximum absolute error | 1 |
| Maximum relative error | 50% |
| Non-zero windows within 5% error | 99.9951% |

Relative error calculations exclude windows with zero exact users.

The high exact-match rate reflects the characteristics of the tested dataset and window sizes. It should not be interpreted as a universal accuracy guarantee.

## 10. Kibana Dashboard Validation

The existing Kibana dashboard was updated to use the final dataset while preserving its saved object IDs and 12 Lens visualizations.

The dashboard time range was updated to match the final dataset:

- Start: 1970-01-01T00:16:51.000Z
- End: 1970-03-01T17:54:24.000Z

The updated dashboard and data view were successfully imported with no warnings.

### Global Dashboard Results

| Metric | Displayed value |
|---|---:|
| Total events | 90,000 |
| Impressions | 63,222 |
| Clicks | 23,516 |
| Conversions | 3,262 |
| CTR | 37.20% |
| Observed CVR | 13.87% |
| Total relative cost | 18.6397 |
| Approximate unique users | 63,466 |

All 12 dashboard panels rendered successfully.

### Campaign Filter Test

Campaign `10341182` was selected using the dashboard's campaign ID control.

| Metric | Expected | Actual |
|---|---:|---:|
| Total events | 2,567 | 2,567 |
| Impressions | 1,653 | 1,653 |
| Clicks | 734 | 734 |
| Conversions | 180 | 180 |
| CTR | 44.40% | 44.40% |
| Observed CVR | 24.52% | 24.52% |

All six tested metrics matched their expected values.

The event distribution and time-series visualizations also responded to the selected campaign.

After clearing the filter, the dashboard returned to the complete dataset of 90,000 events.

## 11. Automated Test Scripts

The following reusable validation scripts were added:

- `elasticsearch/tests/Test-ElasticsearchQueries.ps1`
- `elasticsearch/tests/Compare-BatchStreamingWindows.ps1`

Execution commands:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "elasticsearch/tests/Test-ElasticsearchQueries.ps1"

powershell -NoProfile -ExecutionPolicy Bypass -File "elasticsearch/tests/Compare-BatchStreamingWindows.ps1"
```

These scripts require a running Elasticsearch instance containing the previously indexed final dataset and Spark-generated metrics.

## 12. Limitations

- The Elasticsearch deployment uses a single-node local environment.
- Dataset timestamps represent relative event times mapped to the Unix epoch, not actual campaign dates.
- Observed CVR is an event-based conversion proxy rather than a causal attribution measurement.
- Cardinality accuracy depends on dataset characteristics and precision settings.
- The accuracy tests do not independently measure memory consumption.
- Checkpoint recovery and replay protection tests do not establish unconditional exactly-once delivery under every possible failure scenario.
- The Kibana dashboard currently visualizes raw Elasticsearch events rather than Spark-generated streaming metrics directly.
- Elasticsearch query-based alerts are available, but equivalent persistence of the team's streaming alert lifecycle and benchmark results has not been completed.

## 13. Conclusion

All planned E06 validation tests passed successfully.

The Elasticsearch extension demonstrated successful raw event indexing, search execution, campaign analytics, Spark batch and streaming integration, probabilistic counting, checkpoint recovery, and interactive dashboard functionality using the final 90,000-event dataset.

The existing MongoDB implementation remains unchanged and independent of the Elasticsearch extension.