# C07 — Spark–MongoDB integration

`SparkMongoSink` stores complete campaign/window aggregate snapshots in MongoDB using the existing Java driver 5.1.4. It supports Spark 4.0.1 / Scala 2.13.16 and introduces no extra connector dependency. C08 alert evaluation is available separately; see [C08 rule-based alerts](C08_Rule_Based_Alerts.md). The [C09 dashboard](C09_Streamlit_Dashboard.md) reads stored C07 snapshots with optional periodic refresh.

## Connect Shahd's aggregated stream

At inspection on December 10, 2026, `origin/Shahd` and `origin/develop` contained only `.gitignore`. The sink is implemented and tested with a real stateful Structured Streaming query, ready for this hookup when Shahd's Kafka/aggregation code is available:

```scala
val query = SparkMongoSink.start(
  aggregates = aggregatedStream,
  checkpointPath = "checkpoints/campaigniq-mongo-v1",
  datasetId = stableDatasetNamespace,
  uniqueUsersMethod = "hll", // or "exact", matching the upstream computation
  config = MongoConfig()
)
query.awaitTermination()
```

`aggregatedStream` must contain one COMPLETE aggregate per campaign/window. Raw events and increment-only deltas are not accepted. The sink uses `update` output mode, so each changed window replaces its stored metric values; it does not add them again.

| Input column | Type / meaning |
|---|---|
| campaign | Nonempty string |
| window | Struct of Spark `TimestampType` fields `start` and `end` |
| window_start_seconds, window_end_seconds | Alternative to `window`; integral relative event-time seconds |
| impressions, clicks, conversions | Nonnegative integral cumulative counts |
| unique_impression_users | Nonnegative integral exact count or HLL estimate, identified by the explicit method argument |
| total_cost | Finite nonnegative numeric sum of impression costs |

Windows are `[start, end)`, exactly 300 seconds long and aligned to 300-second boundaries. Fractional timestamp seconds are rejected. The sink preserves relative dataset time, independent of the machine's current clock. It calculates CTR and observed CVR proxy from the supplied counts, writing explicit nulls for zero denominators. It records `unique_users_method`, `dataset_id`, `source=streaming` and Spark `batch_id`. Unspecified input columns are not stored.

For an existing upstream `foreachBatch`, initialize the C06 collections once on the driver and call:

```scala
MongoStorage.initialize(config)
val query = aggregatedStream.writeStream
  .outputMode("update")
  .option("checkpointLocation", checkpointPath)
  .foreachBatch { (batch: org.apache.spark.sql.DataFrame, batchId: Long) =>
    SparkMongoSink.writeBatch(batch, batchId, stableDatasetNamespace, "hll", config)
  }.start()
```

## Identity, retries and checkpoint ownership

The logical unique key is `(dataset_id, source, campaign, window_start_seconds, window_end_seconds)`, using the compound index created by C06. Each document is atomically updated through a MongoDB pipeline. A snapshot is applied only when its `batch_id` is at least the document's stored version. This makes deterministic retries idempotent and prevents an older retry from rolling a newer window back. Existing MongoDB `_id` values are preserved.

**One checkpointed query must own each dataset namespace.** Keep that namespace and checkpoint together across restarts. If the checkpoint is deleted, forked, or the aggregation configuration changes, choose a new namespace for the fresh run. Unrelated queries must not share it: their batch sequences are not comparable. A namespace can combine the event-file fingerprint with a stable pipeline generation, e.g. `<sha256>:campaign-window-v1`.

Spark foreachBatch delivery is at least once. This sink provides idempotent final documents per logical key, not an atomic transaction for the whole micro-batch. A failed write can leave some documents updated; the query fails and the same deterministic batch can be retried from its checkpoint. Consumers may observe that partially updated batch while recovery is in progress. Do not use this sink for additive deltas or nondeterministic aggregate results.

Validation rejects missing/invalid fields, duplicate logical keys and invalid windows before that batch writes. Both the input and canonical projections are cached during the callback, and the full batch is consumed for upstream stateful operators. Owned caches and each partition's MongoDB client are closed after use. Executor partitions use bounded bulks of 512 writes. Initial insert duplicate-key races can be retried; other write/validation/connection failures propagate to Spark. MongoDB retains completed windows after upstream state eviction; there is no deletion or TTL policy here.

## Configuration

Defaults inherited from C06: `MONGO_URI=mongodb://localhost:27018`, `MONGO_DATABASE=campaigniq`. Executors must be able to reach this address. For multi-machine deployments, supply a reachable server address; an executor's localhost is its own machine.

`start()` initializes collections/indexes on the driver and defaults to a 5-second processing trigger. A different Spark `Trigger` can be passed explicitly. Use a durable writable checkpoint location for production.

## Real-data integration verification

Java 21 and a dedicated local MongoDB test server are required. Tests use the committed 14,132 events, not mocks:

```sh
TEST_MONGO=true \
MONGO_URI=mongodb://127.0.0.1:27028 \
MONGO_DATABASE=campaigniq_c07_test \
sbt "Test / runMain SparkMongoSinkChecks"
```

The test requires a database name containing `test`. It creates unique test namespaces and checkpoint folders under ignored `analytics-output/`, preserving the fixtures for inspection. It does not drop databases.

Verified:

- Import a partial real-event aggregation twice without duplicate windows.
- Replace it with the full real aggregation and compare every count, cost and rate.
- Replay the earlier version and confirm newer documents remain unchanged.
- Handle an empty batch and store explicit null rates.
- Reject duplicate keys, missing fields and negative counts without writing that batch.
- Accept Spark's native nested `window.start/end` timestamps.
- Process the real events in two chunks through an actual stateful Structured Streaming query with HLL aggregation.
- Restart using the same checkpoint between chunks, then restart again without new data.
- Compare all 10,414 final campaign/windows, including HLL estimates, with a batch reference on the same events.

See `docs/evidence/C07_integration_validation.txt` for actual pass messages. Tests ran on Spark 4.0.1, Java 21.0.12.1 and MongoDB 8.2.9 on macOS arm64. The exact Compose MongoDB 8.0 image and a Kafka source were not exercised. Shahd's production Kafka reader/watermark policy remains her upstream integration step; the test file source supplies real events to verify C07 independently.

References: [Spark foreachBatch delivery and batch IDs](https://spark.apache.org/docs/4.0.1/streaming/apis-on-dataframes-and-datasets.html#using-foreach-and-foreachbatch), [MongoDB update pipelines](https://www.mongodb.com/docs/manual/tutorial/update-documents-with-aggregation-pipeline/).
