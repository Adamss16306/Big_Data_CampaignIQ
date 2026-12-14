# Live Kafka → Spark → MongoDB → alerts → dashboard

Run from the repository root with Java 21, sbt and the locked dashboard Python
dependencies installed. Start Kafka/MongoDB using `docker compose up -d` and
create the `campaign_events` topic as described in A10. Local endpoints default
to Kafka `localhost:9092` and MongoDB `mongodb://localhost:27018`.

## Start the consumer

```sh
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_TOPIC=campaign_events
export MONGO_URI=mongodb://localhost:27018
export MONGO_DATABASE=campaigniq
export STREAM_SOURCE=kafka
export STREAM_SINK=mongo
export STREAM_DATASET_ID=criteo-live-v1
export STREAM_CHECKPOINT_PATH=checkpoints/criteo-live-v1
sbt 'runMain CampaignIQStreaming kafka'
```

Then in another terminal publish the real sample:

```sh
KAFKA_TOPIC=campaign_events KAFKA_REPLAY_ENABLED=true \
KAFKA_EVENTS_PER_SECOND=50 sbt 'runMain KafkaEventProducer'
```

The Kafka source defaults to the MongoDB sink; file source retains the Parquet
default. `STREAM_SINK=parquet` selects finalized-window Parquet output instead.
MongoDB uses **update** output mode: each changed campaign/window is a complete
snapshot and replaces its stored values with the existing stale-batch guard.
Parquet uses append mode after watermark finalization.

The adapter supplies the nested timestamp window expected by C07. HLL counts
only impression users. The aggregate also carries the accepted maximum event
seconds and exact last impression seconds. The sink persists these fields and
uses the stored maximum observation cutoff to refresh campaign-level alerts.
It does not use wall-clock time or treat a zero denominator as a measured zero.
Old C07 documents without exact last-impression metadata retain their previous
conservative window-end fallback.

Metrics are written before alert evaluations. A failed callback fails the query;
restart from the same checkpoint retries the batch without adding its counts
again. Per-document updates are idempotent, but there is no transaction spanning
all windows and alerts: readers can temporarily see a partially updated batch.

## Start the dashboard

```sh
MONGO_URI=mongodb://localhost:27018 MONGO_DATABASE=campaigniq \
.venv/bin/streamlit run dashboard/app.py
```

Choose **Data source → MongoDB**, **Analysis mode → Streaming**, and the live
namespace. Use **Refresh now** or enable the ten-second refresh toggle. Overview,
campaign filters, comparisons and Alerts read the live persisted results. The
dashboard does not create analytics records. Historical/benchmark views require
their separate batch outputs; streaming data does not fabricate them.

## Restart and source ownership

Keep the namespace, source/topic, checkpoint directory, MongoDB database and
pipeline generation together. `pipeline_runs` binds a namespace to its source
and checkpoint configuration and rejects a mismatched configuration. Do not
delete or replace an owned checkpoint while retaining the namespace: use a new
namespace for a new logical run. Run only one query for each namespace/checkpoint.
The new checkpoint suffix includes the sink and pipeline generation, so legacy
console/Parquet checkpoints are not reused for MongoDB processing.

Continuous mode monitors both queries through `awaitAnyTermination`. For a
bounded catch-up and restart test, set `STREAM_AVAILABLE_NOW=true`; this consumes
the current Kafka offsets and exits. `KAFKA_MAX_OFFSETS_PER_TRIGGER` defaults to
3000 and `STREAM_TRIGGER` defaults to `10 seconds`. `STREAM_PROGRESS_PATH` can
record the bounded metrics query's actual progress for watermark checks.

The watermark is ten minutes **of event time**, not ten minutes of replay wall
time. Kafka only orders within a partition. Interleaving partitions with widely
different event times can legitimately discard old events; size/configure input
batches and watermark policy for the source. Events arriving after their window
expires do not retroactively change stored counts or alerts. Separate producer
runs append records; producer idempotence does not deduplicate repeated replays.

## Reproduce the live integration test

With a real Kafka broker and MongoDB running, set `KAFKA_HOME` to an Apache Kafka
distribution containing `bin/kafka-topics.sh`:

```sh
TEST_MONGO=true KAFKA_HOME=/path/to/kafka \
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:19092 MONGO_URI=mongodb://127.0.0.1:27038 \
.venv/bin/python scripts/test_live_pipeline.py
```

The test creates a fresh three-partition topic, isolated database/namespace and
checkpoints. It sends the committed real events in two chronological chunks using
the production producer and runs the production Kafka consumer after each chunk.
Its 100,000-offset cap lets each entire chunk be consumed in one input batch,
avoiding partition-skew drops while checking the canonical full-sample totals.
It checks every stored window/count/cost/cutoff, every alert state with an
independent Python oracle, dashboard KPIs and refresh, no-new-data restart,
checkpoint ownership rejection, a deliberately expired real event, recorded
watermark drops, and read-only UI behavior. This is a bounded correctness test,
not a throughput benchmark or a proof that arbitrary partition skew is harmless.
It preserves test topics, databases, logs and checkpoints for inspection; it never
drops a normal application database or deletes a production topic.

## Recorded validation — December 14, 2026

The real-broker test passed with Kafka 4.0.1, Spark 4.0.1, Java 21 and MongoDB
8.2.9. The first 7,066 events produced 5,209 windows and 1,710 alert evaluations.
After restart and the second producer run, all 14,132 events produced **10,414
windows and 1,911 alert evaluations**, with every additive count/cost and alert
state checked independently. Persisted HLL estimates and rates matched the batch
reference. There were 42 active rule evaluations, which can overlap by campaign.

The no-new-data restart left stored metrics and alerts unchanged. A mismatched
checkpoint was rejected. One deliberately expired real event was recorded as
dropped by the watermark and did not change the results. Native Streamlit AppTest
verified live KPI updates after refresh, campaign filtering, alert display and
read-only database fingerprints. All three focused tests and the existing nine
regression stages also passed. The tested source fingerprints and explicit scope
limits are in [machine-readable evidence](evidence/Live_Pipeline_Validation.json).
