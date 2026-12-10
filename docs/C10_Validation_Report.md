# C10 — Analytics and dashboard validation

**Result: PASS — all nine stages.** Validation ran on December 10, 2026, using the committed real Criteo sample and a real isolated MongoDB server. No mocked services or fabricated campaign records were used.

The tested baseline was `f82024f8642a95b453038300eab5bc9d965a7139` plus the C10 validation changes. The exact tested Scala, Python, dependency-lock and application configuration files are identified by a SHA-256 manifest in [C10_validation.json](evidence/C10_validation.json). The combined source fingerprint is `f78b7c233132b21b2149d6b788d3301a49a3422bfcf46d49f3574aefaa1878ee`. Documentation and generated evidence are outside that code manifest.

## Results

| Validation | Result | Seconds |
|---|---|---:|
| Scala compilation and regenerated real historical/benchmark/alert outputs | PASS | 26.16 |
| Independent Python reconciliation of every campaign/window, timestamp, rank and benchmark identity | PASS | 0.34 |
| Independent Python reconciliation of all C08 evaluations | PASS | 0.13 |
| Every C06 stored document and compound index after repeated imports | PASS | 7.76 |
| C07 retries, stale batch protection, actual stateful stream and checkpoint restarts | PASS | 16.35 |
| C08 threshold/grace states, alert clearing and stored C07 integration | PASS | 13.29 |
| C09 export-backed metrics, filters, comparisons, alerts and benchmarks | PASS | 2.41 |
| Actual Vega/Arrow datasets compared to raw events and recorded trials | PASS | 1.59 |
| C09 MongoDB views, refresh, streaming-only data, read-only fingerprints and connection errors | PASS | 38.31 |

The fresh run reconciled **14,132 events** from **10,000 real sample rows**:

| Measure | Verified result |
|---|---:|
| Impression events | 10,000 |
| Click events | 3,615 |
| Deduplicated conversion events | 517 |
| Campaigns | 637 |
| Campaign/five-minute windows | 10,414 |
| C08 rule evaluations | 1,911 |
| Active low-CTR evaluations | 8 |
| Active low-observed-CVR evaluations | 12 |
| Active zero-conversion evaluations | 22 |

Active rules can overlap on a campaign; 42 evaluations must not be described as 42 distinct affected campaigns.

## Analytics, stored results and alert checks

The Python analytics oracle independently derives counts, rates, costs and exact impression-user sets from the raw JSON events. It cross-checks event totals against the original sample TSV, including deduplicated conversion identities. C10 strengthens the checks to cover complete unique key sets, event-time bounds and benchmark run/dataset/RSD provenance, duplicate trial identities and finite resource measurements.

The C06 check imports the real outputs twice into a fresh test database, compares every stored document with its export and verifies unique logical indexes. The C07 check processes real event chunks through an actual stateful Structured Streaming query, restarts from the checkpoint, and verifies all final windows against the batch reference. It also tests invalid-input rejection, empty batches, retry idempotence and stale-batch protection.

The alert oracle independently checks every exported state, eligibility condition, observation cutoff and threshold value against real events. C08 integration tests cover conversion-delay pending states, rate-threshold boundaries, null denominators, replacement of active alerts by clear evaluations, stale-cutoff rejection and evaluation of real C07 MongoDB window results.

## Dashboard and chart checks

Native Streamlit AppTest exercises the actual application, including real KPI totals, campaign/time filters, campaign details, two-campaign comparisons, C08 state filters, benchmark runs and campaign selection. Streaming refresh is checked after the test writes additional genuine C07 documents; there is no generated streaming-data fallback. The native periodic-refresh toggle is checked as well.

C10 additionally extracts the actual Arrow datasets serialized into Vega chart payloads. Daily/hourly trends, selected campaigns, time-range controls and detail CVR values are reconciled with an independent grouping of raw real events. This checks both the plotted values and their source counts. Missing periods remain missing, zero denominators remain undefined, and each benchmark point is checked against its recorded trial/runtime/algorithm.

MongoDB fingerprints of all six analytics collections are identical before and after the final dashboard interactions, confirming that those UI reads do not alter stored analytics. Tests also cover a streaming-only database, unavailable-server messages, duplicate records, incomplete exports, collection row limits and proper separation of dataset/source namespaces. Per-window audiences are not added into campaign-level exact or HLL uniques.

Browser rendering and comparison navigation were checked during C09 on the same unchanged production dashboard code. This C10 run adds chart-payload checks; it does not claim a new browser session or automate a 10-second wall-clock timer test.

## Fresh benchmark evidence

This run used three warmed alternating trials per algorithm on the same cached 10,000 impression projection with RSD 0.05:

| Result | Measured value |
|---|---:|
| Median exact runtime | 67.345 ms |
| Median HLL++ runtime | 75.550 ms |
| Mean per-campaign relative error | 0.8549% |
| Maximum per-campaign relative error | 25.00% |

There was no measured HLL speedup on this small sample. RSD is a statistical target, not a per-campaign maximum-error bound. CPU, GC and post-query JVM heap observations are retained for all six trials in the JSON report; heap snapshots are not per-algorithm peak memory. The earlier C05 benchmark evidence remains a separate historical run. These results do not establish full-scale performance.

## Reproduce the complete suite

Use Java 21, sbt, the Python dependencies from `dashboard/requirements.lock.txt`, and a reachable local MongoDB test server. From the repository root:

```sh
TEST_MONGO=true MONGO_URI=mongodb://localhost:27018 \
.venv/bin/python scripts/validate_project.py
```

The runner creates fresh `campaigniq_c10_test_*` databases for batch, streaming, alerts and dashboard stages. It never drops databases and does not use the application's normal database. `TEST_MONGO=true` is required; the URI is passed only through the environment. The runner does not start or stop the MongoDB service.

It regenerates the four analytics/benchmark export directories and C08 alert output under `analytics-output/`, replacing earlier local exports and recording a fresh benchmark run. It forces local Spark with four shuffle partitions, clears `ALERT_*` overrides for a default-rule validation, and enables Python assertions. Raw logs and the default JSON report are saved under ignored `analytics-output/c10/<run-id>/`. A failed stage stops the suite and produces a failed report; cached old pass messages cannot make a run pass.

Optional flags:

- `--sbt-cache /absolute/task-cache`: keep sbt/Coursier state in a task-owned directory.
- `--report /path/to/report.json`: select the JSON evidence destination.

The C09 MongoDB test now accepts `C09_STREAM_FIXTURE_DATABASE`; the C10 runner sets it to the fresh C08 database from the same run. The suite no longer depends on a database left by an earlier session.

## Evidence and environment

- [Machine-readable report, code/input fingerprints and raw benchmark trials](evidence/C10_validation.json)
- [Compact stage/check summary](evidence/C10_validation_summary.txt)
- Raw execution logs remain in the ignored run folder, not committed to Git.

Tested with Python 3.13.0, Streamlit 1.68.0, pandas 2.3.3, Altair 6.4.0, PyMongo 4.20.2, PyArrow 26.0.1, and MongoDB 8.2.9. The trial metadata records Spark 4.0.1 and Java 21.0.12.1.

## Scope limits

C10 validates Tasbeeh's analytics, storage, alert and dashboard modules. The actual streaming test uses a file source containing real Criteo events. A live Kafka broker, external ad platform, Shahd's unreleased Kafka reader/watermark policy and the exact Compose MongoDB 8.0 image were not exercised. Full live pipeline integration remains shared team work. The sample does not prove business causality, complete conversion attribution, transactional whole-batch reads, multi-user load capacity or production-scale performance.
