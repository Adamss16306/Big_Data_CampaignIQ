# C09 — Streamlit campaign dashboard

`dashboard/app.py` is a read-only interface to the actual C01–C08 results. It contains no generated campaigns, synthetic trends, invented client names or mock fallback data. The earlier inline concept preview is separate from this application.

## Start locally

Run from the repository root with Python 3.13 (the tested version):

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r dashboard/requirements.lock.txt
```

Prepare the real exports with Java 21 and sbt if they are not already present:

```sh
sbt "runMain HistoricalAnalysis" "runMain DistinctBenchmark" "runMain GenerateAlerts"
.venv/bin/python -m streamlit run dashboard/app.py
```

Open the printed local URL, normally `http://127.0.0.1:8501`. Windows users can use `.venv\Scripts\python.exe` in place of `.venv/bin/python`. The dashboard defaults to **Spark exports / Historical** and reads `analytics-output/`. An `ANALYTICS_OUTPUT` environment variable or the Export folder field can select another export directory. No dependency installation, Scala job or database write is launched from the UI.

Direct Python dependencies are pinned in `dashboard/requirements.txt`; the tested full dependency set is in `requirements.lock.txt`. `.streamlit/config.toml` supplies the light theme, violet accent and loopback binding. C09 does not deploy a hosted site or add an authentication system.

## Views

- **Overview:** impressions, clicks, observed conversions and weighted CTR; period-level trend points; campaign rankings and scoped CSV download.
- **Campaign details:** observed CVR proxy, relative impression cost, historical exact audience/frequency where valid, trend controls and stored per-window metrics.
- **Compare campaigns:** two distinct campaigns from the current dataset and event-time scope, with count, percentage and relative-cost comparisons. Campaign goals are unknown; comparisons do not automatically recommend budget changes.
- **Alerts:** C08 active, clear, pending and insufficient-data states; campaign/rule/state filters; stored thresholds, grace and observation cutoffs; filtered CSV export. Active rule evaluations and distinct affected campaigns are reported separately.
- **Benchmarks:** independent dataset/run selection, exact/HLL median measured runtime, observed mean/maximum relative error, individual trial plot, campaign count comparison and resource evidence.

Navigation, source and analysis mode are in the sidebar. Campaign IDs remain anonymized. There are no actual client names, revenue or real currency values in the dataset, so the app does not invent those fields or report ROAS.

## MongoDB and streaming

Start the existing MongoDB service and store historical/benchmark/alert results as needed:

```sh
docker compose up -d mongodb
sbt "runMain StoreAnalytics"
sbt "runMain GenerateAlerts dataset/campaign_events.jsonl analytics-output --store"
```

Defaults are `MONGO_URI=mongodb://localhost:27018` and `MONGO_DATABASE=campaigniq`. Set these environment variables before launching Streamlit for a different server. The URI is not rendered in the interface or user-facing connection errors.

Choose **MongoDB / Streaming** to inspect actual C07 `streaming_metrics` snapshots, including a database with no historical metrics. Dataset namespace is discovered separately for each view and source. A missing streaming namespace is shown as an empty state, not replaced with historical or simulated data.

**Refresh now** rereads the selected source. **Refresh every 10 seconds** uses a native Streamlit fragment timer while the browser session is active. Auto-refresh is available for MongoDB; it polls stored aggregate results rather than opening its own Kafka consumer. No current metrics are cached across refreshes. With full event-time range enabled, newly stored windows enter the scope automatically. A user-selected range stays limited to its selected complete windows.

The footer's “Read at” timestamp describes the dashboard read, not when the source campaign generated an event or when MongoDB last changed. The highest stored C07 batch ID and relative window bounds provide source context. C07 writes are not whole-batch transactions, so a read may briefly include partially updated snapshots. C08 evaluations run independently; the dashboard does not assume they were recalculated by refreshing the metrics.

The actual Kafka reader/producer must be running and connected to C07 for new streaming snapshots to appear. C09 itself does not start that upstream pipeline.

## Metric and filter semantics

- Ratios use summed numerators and denominators, never a mean of campaign CTRs. Undefined denominators display as undefined/null.
- Conversion events can arrive after their clicks. Observed CVR is an event-count proxy, not a matched customer funnel or attribution guarantee.
- Historical full-dataset campaign details can show `unique_impression_users` and impressions/users. A narrower time range and all streaming campaign summaries omit that audience/frequency: exact or HLL counts from overlapping windows cannot be added into campaign uniques. Individual window estimates retain their method in the raw window table.
- Time filters use aligned relative dataset seconds and include only complete `[start,end)` five-minute windows. Epoch-derived 1970 dates are not current calendar dates.
- Trend grouping is by relative dataset day, hour or five-minute window. Dots represent observed stored periods; missing periods are not silently filled with zeros or interpolated into activity. A period containing conversions but no clicks legitimately has zero observed clicks.
- Alert views retain their original campaign-level C08 scope, including source and cutoff. Chart time filters do not silently reinterpret a stored alert as a smaller-window evaluation. State/rule filters apply to the alert table and download; summary counts describe all stored states/rules for the selected campaigns.
- Benchmark run/dataset selection is independent of historical/streaming selection. It never silently joins a streaming namespace to an unrelated benchmark dataset. RSD is a statistical target, not a maximum per-campaign error guarantee. Heap snapshots are JVM-wide post-query readings, not per-algorithm peak memory.
- Cost is explicitly labelled **Relative cost**. No currency symbol or monetary return is inferred.

## Data contract and error handling

The repository adapter reads only six analytics collections: `historical_metrics`, `window_metrics`, `streaming_metrics`, `alerts`, `benchmark_counts` and `benchmark_trials`. MongoDB reads are filtered by dataset/source where appropriate; benchmark reads are matched to the selected run. Export reads require Spark's `_SUCCESS` marker before accepting a directory. Missing optional outputs show contextual empty states; incomplete/malformed outputs show errors.

Required columns, nonempty identities, duplicate keys, finite/nonnegative metrics, integral counts, aligned windows and C08 state/active agreement are checked. The adapter refuses results exceeding 100,000 matching records per collection instead of truncating and displaying misleading totals. This is a development/sample dashboard; larger deployments should add server-side campaign/time pagination and aggregation before relaxing that guard. Charts require hour/day grouping when more than 4,000 periods would be plotted; full tables/downloads remain available within the collection guard.

CSV downloads retain raw fractional rates and scope. String values that could be interpreted as spreadsheet formulas are prefixed in the app's download helper. The dashboard code makes no MongoDB mutations.

## Verification

Export-backed tests require the real C01/C04/C08 outputs:

```sh
.venv/bin/python scripts/test_dashboard.py
```

MongoDB tests use a dedicated fresh fixture database and real persisted results from the C08 integration test. First run the existing C08 real-data test once against the isolated local MongoDB server:

```sh
TEST_MONGO=true MONGO_URI=mongodb://127.0.0.1:27028 \
MONGO_DATABASE=campaigniq_c08_test sbt "Test / runMain AlertChecks"

TEST_MONGO=true MONGO_URI=mongodb://127.0.0.1:27028 \
.venv/bin/python scripts/test_dashboard_mongo.py
```

The C09 MongoDB test automatically chooses a fresh `campaigniq_c09_test_*` database unless `MONGO_DATABASE` is supplied. It refuses an existing streaming fixture in that destination. It copies actual exported and C07/C08 result documents, tests read-only views and a refresh after additional real documents are written by the test, and preserves the database for inspection. It never drops databases. The app itself performs only reads. C10 also compares document fingerprints before/after UI interactions. The optional `C09_STREAM_FIXTURE_DATABASE` environment variable selects a fresh C08 fixture database instead of the default `campaigniq_c08_test`.

Verified totals: 10,000 impressions, 3,615 clicks, 517 conversions, 637 campaigns, 10,414 windows and 1,911 C08 evaluations. Tests also exercise partial campaign/time scopes, correct weighted rates, omission of non-additive audiences, campaign details/comparison, alert source/state filters, benchmark runs/campaigns, dataset isolation, duplicate/row-limit/incomplete-export rejection, missing-data states, streaming-only storage and sanitized unavailable-server handling. The auto-refresh toggle and native fragment configuration were tested; manual refresh was verified after actual new MongoDB writes.

Browser QA verified rendering of real KPIs and the trend chart, sidebar navigation and campaign comparison. Narrow-screen review caught and fixed header overlap and comparison number formatting. HTTP health returned `ok`. Test environment: Python 3.13, Streamlit 1.68.0, pandas 2.3.3, Altair 6.4.0 and PyMongo 4.20.2; MongoDB 8.2.9. No live advertising platform or Kafka source was required for these dashboard checks.

Evidence: `docs/evidence/C09_dashboard_validation.txt`. Native timer behavior follows [Streamlit fragments](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment); UI checks use [Streamlit AppTest](https://docs.streamlit.io/develop/concepts/app-testing).

For the full repeatable suite, including chart-payload checks against raw events, see [C10 validation](C10_Validation_Report.md).
