# Tasbeeh — C01–C10

This branch contains C01–C10, built on Adam's existing ingestion commit `91428df` and shared real sample. C07 adds a tested Spark foreachBatch sink. C08 adds configurable rule-based alerts. C09 adds the Streamlit dashboard. C10 validates the full analytics/dashboard scope with fresh real-data evidence.

| Card | Implementation |
|---|---|
| C01 | Spark SQL historical analysis of the real shared event file |
| C02 | Campaign counts, cost, CTR, observed CVR proxy and rankings; historical five-minute summaries |
| C03 | Exact distinct impression users per campaign and historical window |
| C04 | Spark HyperLogLog++ comparison against exact counting on the same input |
| C05 | Alternating repeated trials with wall time, process CPU, GC time and JVM heap snapshots |
| C06 | MongoDB collection/key validators and indexes; import real batch results using the Java driver |
| C07 | Spark–MongoDB idempotent campaign/window snapshots; see [hookup and tests](C07_Spark_MongoDB_Integration.md) |
| C08 | Configurable campaign alerts with conversion grace; see [execution and tests](C08_Rule_Based_Alerts.md) |
| C09 | Streamlit views for real historical/streaming results, alerts and benchmarks; see [setup and tests](C09_Streamlit_Dashboard.md) |
| C10 | Reproducible real-data validation; see [results and commands](C10_Validation_Report.md) |

## Run C01–C05

Use Java 21, sbt 1.11.7, Scala 2.13.16 and Spark 4.0.1. Run from the repository root:

```sh
sbt compile
sbt "runMain HistoricalAnalysis"
sbt "runMain DistinctBenchmark"
python3 scripts/validate_analytics.py
```

No full dataset download is required. Input defaults to `dataset/campaign_events.jsonl` (14,132 real events). Commands accept an optional input path and output directory. Benchmark additionally accepts repeats (default 3, minimum 2) and RSD (default 0.05, supported 0.01–0.3):

```sh
sbt "runMain DistinctBenchmark dataset/campaign_events.jsonl analytics-output 5 0.05"
```

Outputs under `analytics-output/`: `historical_metrics`, `window_metrics`, `benchmark_counts`, `benchmark_trials`. Each contains Spark JSON part files. Reruns replace these local directories. These commands produce historical and benchmark outputs. Run `GenerateAlerts` separately for C08 alert output. SHA-256 of the event file identifies the dataset.

## Definitions and measured evidence

Impressions and clicks come from the canonical generated events. Conversions are the 517 deduplicated conversion events, not the 518 repeated conversion flags in source rows. Adam's conversion identity and campaign selection are preserved. CTR is clicks/impressions; observed CVR proxy is conversion events/clicks. Rates are fractions and undefined denominators are null. Delayed conversion events remain at their recorded times, so CVR is an observed event ratio rather than a cohort conversion rate. Cost is a relative Criteo indicator, not currency. Unique counts include impression users only and cannot be added across campaigns or windows to obtain a global audience.

Historical windows use `[start, end)` intervals of 300 relative event-time seconds. They are labelled `batch_reference`. These historical exports remain offline; C07 separately provides the streaming sink and checkpoint integration. Epoch-derived 1970 dates are relative dataset times, not actual advertising calendar dates.

The independent Python check verifies source TSV event counts and all 637 campaign and 10,414 window aggregates, exact users, rates, rankings and benchmark provenance. See `docs/evidence/analytics_validation.json` and raw `benchmark_trials.json`.

Measured run: 10,000 impressions, 3,615 clicks, 517 conversions. HLL mean relative error 0.8549%; maximum 25% on a small campaign. Median exact runtime 84.963 ms versus HLL 88.196 ms: no speedup on this development sample. Both algorithms use the same cached impression projection, grouping and partitions, with warmups and three alternating trials. RSD is statistical, not a per-campaign bound. Heap values are JVM-wide post-query snapshots, not isolated algorithm peak memory. This sample does not establish full-scale performance.

## C06 — MongoDB collection design and real batch import

The existing Compose service publishes MongoDB on localhost:27018. The Java driver is pinned to 5.1.4. The Spark-MongoDB connector is not included.

```sh
docker compose up -d mongodb
sbt "runMain StoreAnalytics"
```

Defaults: `MONGO_URI=mongodb://localhost:27018`, `MONGO_DATABASE=campaigniq`. Override these environment variables for another server. `StoreAnalytics [output-directory]` creates collections/indexes and imports completed batch JSON. Reimport replaces matching logical documents without dropping collections.

| Collection | Unique logical key | Current contents |
|---|---|---|
| historical_metrics | dataset_id, source, campaign | Real batch campaign metrics |
| window_metrics | dataset_id, source, campaign, window_start_seconds, window_end_seconds | Real historical window metrics |
| benchmark_counts | dataset_id, run_id, campaign | Real exact/HLL comparison |
| benchmark_trials | dataset_id, run_id, algorithm, trial | Real timing/resource trials |
| streaming_metrics | dataset_id, source, campaign, window_start_seconds, window_end_seconds | Schema/index design from C06; C07 writes streaming snapshots |
| alerts | dataset_id, source, campaign, rule | C08 stores current rule evaluations |

Key fields are required and typed by MongoDB validators. Unique compound indexes prevent duplicate logical records; additional indexes support campaign, window and active-alert lookups. MongoDB manages `_id`; repeated imports match by the unique logical key and preserve existing document identities. Batch import is restricted to the four completed historical/benchmark export collections. C07 adds its foreachBatch sink separately. C08 adds alert evaluation, and C09 provides the read-only Streamlit dashboard.

C06 regression checks use real JSON exports and an isolated MongoDB database, import twice, compare every document and check indexes plus empty future-feature collections:

```sh
TEST_MONGO=true MONGO_DATABASE=campaigniq_c01_c06_test sbt "Test / runMain MongoBatchChecks"
```

Use a dedicated empty test database. The check refuses to run without `TEST_MONGO=true`. Local verification used Java 21.0.12.1 and MongoDB 8.2.9 on macOS arm64; the exact Compose MongoDB 8.0 deployment was not tested here.
