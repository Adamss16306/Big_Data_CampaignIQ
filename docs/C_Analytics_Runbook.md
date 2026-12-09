# Tasbeeh — C01–C10 analytics

Implementation lives on `Tasbeeh`, based on Adam's ingestion commit `91428df`. `main` and `develop` are unchanged. This work covers C cards only.

## Card coverage

| Card | Implementation | Validation / remaining work |
|---|---|---|
| C01 | `HistoricalAnalysis`: Spark SQL over the shared real event file | Every campaign reconciled against an independent Python oracle and source TSV totals |
| C02 | Event counts, cost, CTR, observed CVR proxy, dense campaign rankings | Counts, costs, null denominators and ranks checked for all 637 campaigns |
| C03 | Exact distinct impression users per campaign | Independent Python sets agree for every campaign and window |
| C04 | Spark HyperLogLog++ (`approx_count_distinct`) versus exact counting | Same cached impression rows, campaign groups and partitions |
| C05 | Alternating repeated trials after both algorithms warm up | Wall time, process CPU time, GC time and JVM heap snapshots recorded; see evidence |
| C06 | MongoDB collections, extensible key validators, compound unique and query indexes | Real historical, window, alert and benchmark results stored and read back |
| C07 | `MongoStorage.writeStreamingBatch` foreachBatch adapter; stable SHA-256 identities and replacement upserts | Real window aggregates written twice without duplication. **Pending live hookup with Shahd's streaming producer**, which is absent from `origin/Shahd` at inspection time |
| C08 | Configurable CTR, low observed CVR and zero-conversion alerts | Threshold evaluations independently checked; grace suppression and active-to-inactive replacement tested |
| C09 | Streamlit historical metrics, campaign/dataset filters, rankings/charts, windows, alerts, benchmark tables, CSV download | AppTest checks real export and MongoDB data; explicit missing-data/streaming states |
| C10 | Independent analytics reconciliation, real MongoDB storage/retry checks, dashboard regression checks | Passes for Tasbeeh's modules. Full Kafka-to-streaming integration belongs to the shared integration work and remains unverified |

## Run

Use Java 21, sbt 1.11.7, Scala 2.13.16 and Spark 4.0.1. Mongo Spark connector is pinned to 11.0.0 (Spark 4 / Scala 2.13). Python dashboard was tested with Python 3.13; use the lock file to reproduce its environment.

Run from the repository root. No original full dataset download is required:

```sh
sbt compile
sbt "runMain HistoricalAnalysis"
sbt "runMain DistinctBenchmark"
python3 scripts/validate_analytics.py

python3 -m venv .venv
.venv/bin/python -m pip install -r dashboard/requirements.lock.txt
.venv/bin/python -m streamlit run dashboard/app.py
```

Historical and benchmark commands accept optional input event path and output directory. Benchmark also accepts repeats (default 3, minimum 2) and RSD (default 0.05, supported range 0.01–0.3):

```sh
sbt "runMain DistinctBenchmark dataset/campaign_events.jsonl analytics-output 5 0.05"
```

The output directories are `historical_metrics`, `window_metrics`, `alerts`, `benchmark_counts` and `benchmark_trials` under `analytics-output/`. Spark produces JSON part files. Reruns replace those local export directories. They are ignored by Git. The SHA-256 of the exact event file is stored as `dataset_id` in every result.

For MongoDB, start the existing shared Compose service (requires Docker):

```sh
docker compose up -d mongodb
sbt "runMain StoreAnalytics"
```

Defaults: `MONGO_URI=mongodb://localhost:27018`, `MONGO_DATABASE=campaigniq`. Set those environment variables for a different server. `StoreAnalytics` creates collections/indexes and upserts real Spark results. It does not drop collections. Run twice to verify idempotence. Select **MongoDB** in the dashboard and press **Refresh data** for new writes. The dashboard reads at most 100,000 documents per collection and reports an error instead of silently truncating data.

## Metric definitions

- One impression per original sample row; clicks are the generated click events.
- Conversions are the 517 deduplicated conversion events, rather than 518 repeated source-row conversion flags. Conversion identity and campaign selection reuse Adam's event transformation.
- `ctr = clicks / impressions`; `observed_cvr_proxy = conversions / clicks`. Both are fractions, undefined denominators produce JSON null. Costs are relative Criteo indicators, not currency.
- Distinct users include impression users only. Per-campaign audiences must not be added to claim a global unique audience.
- Windows are `[start, end)` in 300-second relative event-time intervals. Conversion events stay at their recorded timestamps, even after the last impression. Same-window CVR is an observed event ratio, not cohort conversion attribution.
- Exported `window_metrics` are labelled `source=batch_reference`. They are never presented as live streaming results. The 1970 UTC dates reflect relative dataset seconds mapped to a fixed epoch, not actual advertising calendar dates.

## Alerts

Defaults follow the numeric thresholds in Adam-IR's search/analytics queries: low CTR below 25% with at least 50 impressions; low observed CVR below 10% with at least 20 clicks; zero conversions with at least 10 clicks. They are configurable through:

| Variable | Default |
|---|---:|
| `ALERT_MIN_IMPRESSIONS` | 50 |
| `ALERT_MIN_CTR` | 0.25 |
| `ALERT_MIN_CLICKS` | 20 |
| `ALERT_MIN_CVR` | 0.10 |
| `ALERT_ZERO_CONVERSION_CLICKS` | 10 |
| `ALERT_CONVERSION_GRACE_SECONDS` | 604800 |

The seven-day grace is a configurable conservative default, not a proven conversion-delay cutoff. CVR and zero-conversion rules wait until the observed dataset event-time cutoff is at least that far beyond the campaign's last impression. They do not use the computer's current date. This reduces premature alerts but cannot establish conversion attribution or guarantee complete observation. Inactive evaluations are also upserted so a formerly active alert can clear after rerunning analysis.

Current alert output covers historical campaign aggregates. Streaming conversion alerts require an agreed event-time observation cutoff and campaign attribution policy; the adapter does not invent either.

## MongoDB contract and Shahd handoff (C07)

Collections:

| Collection | Unique logical key |
|---|---|
| historical_metrics | dataset_id, source, campaign |
| window_metrics / streaming_metrics | dataset_id, source, campaign, window_start_seconds, window_end_seconds |
| alerts | dataset_id, source, campaign, rule |
| benchmark_counts | dataset_id, run_id, campaign |
| benchmark_trials | dataset_id, run_id, algorithm, trial |

`_id` is SHA-256 of the JSON-encoded key struct. Duplicate/null keys are rejected before writing; unique compound indexes enforce the same contract. Writes replace the complete aggregate and upsert new keys, so retrying the same batch is safe. There is no increment-on-retry behavior. Dataset IDs must remain stable across checkpoint recovery. Benchmark runs retain separate run IDs.

Shahd should pass **one complete aggregate per campaign/window**, not raw events or deltas. Required columns are `campaign`, `window_start_seconds`, `window_end_seconds`, `impressions`, `clicks`, `conversions`, `unique_impression_users`, `total_cost`, `ctr`, `observed_cvr_proxy`. Include an extra `unique_users_method` field (`exact` or `hll`) when streaming uses approximation. Seconds must be integral; campaign is a string. An HLL user count is a window estimate, and estimates must not be summed across windows as unique users.

```scala
val config = MongoConfig()
MongoStorage.initialize(config) // once on the driver
// aggregatedStream is supplied by Shahd; normalize its nested window to the above fields.
val query = aggregatedStream.writeStream
  .outputMode("update")
  .option("checkpointLocation", checkpointPath)
  .foreachBatch { (batch: org.apache.spark.sql.DataFrame, batchId: Long) =>
    MongoStorage.writeStreamingBatch(batch, stableDatasetId, config)
  }.start()
query.awaitTermination()
```

The adapter has been tested with the real 10,414-window batch reference and MongoDB. This is not a claim that the Kafka source, event-time watermark, streaming state recovery or Shahd's code has been tested. `origin/Shahd` was still the initial `.gitignore` branch at inspection. Keep C07 open until that live hookup is verified. Do not merge into main as part of this work.

## Validation and measured evidence

```sh
python3 scripts/validate_analytics.py
.venv/bin/python scripts/test_dashboard.py
sbt "Test / runMain AnalyticsChecks"
# Optional integration checks against a separate disposable database:
TEST_MONGO=true MONGO_DATABASE=campaigniq_test sbt "Test / runMain AnalyticsChecks"
# After StoreAnalytics has run twice in that same database:
MONGO_DATABASE=campaigniq_test .venv/bin/python scripts/validate_mongo.py
```

`validate_mongo.py` expects the dedicated `real-sample-check` dataset written by `AnalyticsChecks`; it only reads. `AnalyticsChecks` writes test data only when `TEST_MONGO=true`. Use an isolated test database for it.

Evidence in `docs/evidence/` records the actual run, not fabricated results. Tested locally with Java 21.0.12.1, Spark 4.0.1, MongoDB 8.2.9 on macOS arm64. The shared Compose image remains MongoDB 8.0; that exact Docker deployment was not run here.

The shared sample produced 10,000 impressions, 3,615 clicks, 517 conversions, 637 campaigns and 10,414 campaign/windows. Every campaign/window metric, rate and exact user count was reconciled with a separate Python implementation. Benchmarks used the same cached impression projection, per-campaign grouping and shuffle settings, with warmups and three alternating trials each. HLL mean relative error was 0.8549%; maximum was 25%. Median exact time was 84.963 ms versus 88.196 ms for HLL in this run: **no speedup on this small sample**. Small group counts can have high relative errors; RSD is not a per-group error guarantee. Heap observations are JVM-wide after-query snapshots, not peak or isolated algorithm memory. These development results do not establish full-scale performance.

References: [MongoDB 11.0 Spark 4 support](https://www.mongodb.com/docs/spark-connector/current/release-notes/), [replacement/upsert options](https://www.mongodb.com/docs/spark-connector/current/batch-mode/batch-write-config/), [Spark approximate distinct semantics](https://spark.apache.org/docs/4.0.0/api/sql/).
