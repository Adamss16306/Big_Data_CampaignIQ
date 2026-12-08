# E05 – Implement Search and Analytics

## 1. Objective

Implement Elasticsearch search and analytical capabilities for CampaignIQ and provide an interactive Kibana dashboard for campaign performance monitoring.

This extension operates independently of the MongoDB implementation used by the Big Data team.

## 2. Environment

- Elasticsearch: 8.17.0
- Kibana: 8.17.0
- Elasticsearch index: `campaigniq-events`
- Git branch: `Adam-IR`
- Data source: `dataset/campaign_events.jsonl`
- Indexed documents: 14,132
- Dataset: Real Criteo attribution sample

## 3. Search and Analytics Implementation

A collection of 41 reusable Elasticsearch queries was organized into nine files under `elasticsearch/queries/`.

| File | Purpose |
|---|---|
| 01_exact_match_search.http | Exact campaign, user and event searches |
| 02_range_queries.http | Time and numerical range filtering |
| 03_boolean_queries.http | Combined search conditions |
| 04_sorting_pagination.http | Result ordering and pagination |
| 05_campaign_aggregations.http | Campaign-level statistics |
| 06_ctr_cvr.http | Campaign performance ratios |
| 07_unique_users.http | Exact and approximate cardinality |
| 08_time_based_analytics.http | Temporal event analysis |
| 09_campaign_alerts.http | Campaign performance alert conditions |

The queries use Elasticsearch Query DSL and can be executed through Kibana Dev Tools.

## 4. Global Analytics Results

| Metric | Result |
|---|---:|
| Total events | 14,132 |
| Impressions | 10,000 |
| Clicks | 3,615 |
| Conversions | 517 |
| Attributed conversions | 284 |
| CTR | 36.15% |
| Observed CVR | 14.3015% |
| Attributed CVR | 7.8562% |
| Exact unique users | 9,981 |
| Approximate unique users | 9,965 |
| Total relative cost | 2.78212307545 |

CTR is calculated as clicks divided by impressions.

Observed CVR is calculated as conversions divided by clicks. It represents an observed event-count ratio rather than a cohort-based conversion rate.

## 5. Probabilistic Analytics

Elasticsearch cardinality aggregation uses HyperLogLog++ to estimate the number of distinct users.

The dashboard estimate was compared against an independently calculated exact count.

| Metric | Result |
|---|---:|
| Exact cardinality | 9,981 |
| Approximate cardinality | 9,965 |
| Absolute error | 16 |
| Relative error | 0.1603% |

Multiple precision thresholds were included in the reusable queries to investigate the accuracy and memory trade-off.

These results demonstrate approximate cardinality estimation on the development sample. They do not constitute a controlled execution-time or memory benchmark.

## 6. Time-Based Analytics

Temporal analytics were implemented using Elasticsearch date histogram aggregations, including daily aggregation and five-minute windows.

The five-minute window test returned 12 buckets covering one hour, with six events distributed across four non-empty buckets.

Empty time buckets were retained to represent periods without recorded activity.

The timestamps use a synthetic Unix epoch reference while preserving the dataset's relative event timing.

## 7. Campaign Performance Alerts

Three analytical alert conditions were implemented.

| Alert category | Matching campaigns |
|---|---:|
| High clicks and low observed CVR | 12 |
| Low CTR | 8 |
| Click activity without conversions | 22 |

The alert thresholds are configurable demonstration rules rather than validated business thresholds.

These queries identify potentially underperforming campaigns. They do not implement scheduled notifications or automated alert delivery.

## 8. Kibana Dashboard

Dashboard name:

**CampaignIQ - Campaign Performance Analytics**

The dashboard contains eight KPI metrics and four analytical visualizations:

- Total Events
- Impressions
- Clicks
- Conversions
- CTR
- Observed CVR
- Total Relative Cost
- Approximate Unique Users
- Event Distribution
- Event Activity Over Time
- Top 10 Campaigns by Event Volume
- Campaign Performance Table

A campaign ID control enables interactive campaign filtering.

The dashboard calculates its metrics from indexed Elasticsearch documents rather than hard-coded values.

## 9. Dashboard Export and Import

The dashboard was exported as a Kibana saved objects file:

`elasticsearch/dashboards/campaigniq_dashboard.ndjson`

The export file size was 36,589 bytes.

An import test was performed in the existing Kibana environment. The imported dashboard and its data view were restored as new saved objects.

The visible KPI values, charts and campaign control were successfully restored.

Importing into a separate machine or a clean Kibana installation has not yet been tested.

## 10. Independent Validation

PowerShell was used to independently calculate metrics directly from the original JSONL event file.

The validation confirmed:

- Total event count
- Impression count
- Click count
- Conversion count
- Exact unique user count
- CTR and observed CVR
- Total relative cost
- Top ten campaign rankings
- Campaign-level event counts and performance ratios

The independently calculated global metrics and top ten campaign results matched the corresponding Elasticsearch and dashboard results, allowing for display rounding and floating-point precision.

## 11. Execution Instructions

Start the IR infrastructure:

```powershell
docker compose -f docker-compose.ir.yml up -d
```

Verify the indexed documents:

```powershell
curl.exe "http://localhost:9200/campaigniq-events/_count?pretty"
```

Open Kibana:

`http://localhost:5601`

To execute analytical queries, open Dev Tools and copy the required query from `elasticsearch/queries/`.

To restore the dashboard, navigate to Stack Management, Saved Objects, Import, and select `campaigniq_dashboard.ndjson`.

The Elasticsearch index must already exist and contain the required event documents.

Set the dashboard time range to cover the indexed event timestamps.

## 12. Limitations

- Testing was performed using 14,132 real events from the shared development sample.
- The planned 50,000–100,000-event demonstration workload has not yet been tested.
- Click timestamps use impression time as a proxy.
- Cost values are relative and do not represent actual currency amounts.
- Conversion delays and incomplete sampled user journeys affect observed CVR interpretation.
- Approximate cardinality does not guarantee exact results.
- Dashboard refresh reflects indexed data, but live Spark-to-Elasticsearch integration is outside the scope of this card.
- Dashboard portability was tested within the same Kibana environment.

## 13. Conclusion

E05 implemented Elasticsearch search, campaign aggregations, probabilistic analytics, temporal analysis, analytical alert conditions and an interactive Kibana dashboard.

The implementation was validated against the original real event sample and provides reusable search queries and an exportable dashboard for the CampaignIQ IR extension.