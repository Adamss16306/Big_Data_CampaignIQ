# CampaignIQ

Real Criteo campaign ingestion and historical analytics using Scala, Spark, Kafka and MongoDB.

- [Dataset and ingestion setup](docs/Dataset_Setup.md)
- [Infrastructure setup](docs/A10_Infrastructure_Setup.md)
- [Tasbeeh's C01–C10 analytics and MongoDB integration](docs/C_Analytics_Runbook.md)

```sh
sbt "runMain HistoricalAnalysis" "runMain DistinctBenchmark"
python3 scripts/validate_analytics.py
```

Use Java 21 and sbt. The shared real dataset is included. C06 can import the generated batch results into MongoDB with `sbt "runMain StoreAnalytics"`.

Current branch scope is C01–C10. [C07 Spark–MongoDB sink and hookup instructions](docs/C07_Spark_MongoDB_Integration.md) include real-data retry and checkpoint-restart tests. [C08 rule-based alerts](docs/C08_Rule_Based_Alerts.md) support historical data and stored streaming metrics; [C09 Streamlit dashboard](docs/C09_Streamlit_Dashboard.md) displays the real historical, streaming, alert and benchmark results.

## Active project dataset

Project entry points now use Adam's final demo dataset: `dataset/criteo_demo.tsv`
(63,222 cleaned records) and `dataset/campaign_events_demo.jsonl` (90,000 events).
The older 10,000-record files are retained only as explicit regression fixtures.
[Demo integration and isolated replay setup](docs/Demo_Dataset_Integration.md).

## Dashboard

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r dashboard/requirements.lock.txt
.venv/bin/python -m streamlit run dashboard/app.py
```

The dependency lock pins Streamlit 1.55.0 for Safari 18.3 compatibility. Streamlit
1.68.0 fails before rendering on that browser with `e.keys().toArray is not a
function`. Install the lockfile when updating an existing environment; refreshing
the browser alone does not fix the incompatible frontend.

Generate the real analysis exports first using the runbook. Choose MongoDB / Streaming to read C07 snapshots; the dashboard has no mock-data fallback.

## Validation

[C10 results and reproducible validation](docs/C10_Validation_Report.md) cover real analytics, MongoDB storage, streaming recovery, alerts and dashboard charts.

```sh
TEST_MONGO=true MONGO_URI=mongodb://localhost:27018 .venv/bin/python scripts/validate_project.py
```

The suite regenerates local exports and uses fresh test databases. Live Kafka/platform integration is outside this validation.

# Live integration

For Kafka → Spark → MongoDB → alerts → Streamlit setup and real-broker checks,
see [the live pipeline guide](docs/Live_Pipeline.md). Kafka processing defaults
to MongoDB and requires an explicit `STREAM_DATASET_ID` tied to its checkpoint.

## Information Retrieval (IR) Extension

CampaignIQ includes an independent Elasticsearch extension for the Information Retrieval course, while preserving the original MongoDB-based Big Data pipeline.

- [Elasticsearch Setup and Usage Guide](docs/README_IR.md)
- [E07 — Elasticsearch Documentation Report](docs/E07_Elasticsearch_Documentation_Report.md)