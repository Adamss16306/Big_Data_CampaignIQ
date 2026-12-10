# C08 — Rule-based campaign alerts

C08 evaluates real campaign metrics, exports alert evaluations and stores their current state in the C06 `alerts` collection. It supports historical events and campaign totals aggregated from C07's stored streaming windows. No mock campaign records, external notifications or dashboard are included.

## Rules and configuration

Default numeric rules match Adam-IR's existing `elasticsearch/queries/09_campaign_alerts.http`. Rates are fractions:

| Rule | Eligible sample | Trigger |
|---|---|---|
| low_ctr | At least 50 impressions | CTR < 0.25 |
| low_observed_cvr | At least 20 clicks and mature observation | Conversion events / clicks < 0.10 |
| clicks_without_conversions | At least 10 clicks and mature observation | Zero observed conversion events |

Environment overrides:

| Variable | Default |
|---|---:|
| ALERT_MIN_IMPRESSIONS | 50 |
| ALERT_MIN_CTR | 0.25 |
| ALERT_MIN_CLICKS | 20 |
| ALERT_MIN_CVR | 0.10 |
| ALERT_ZERO_CONVERSION_CLICKS | 10 |
| ALERT_CONVERSION_GRACE_SECONDS | 604800 |

The seven-day conversion grace is a configurable conservative starting value, not an agreed or empirically proven maximum delay. A campaign is conversion-mature only when its explicit observed-through event-time cutoff is at least the configured grace beyond its last impression. It never uses the current wall-clock date. For stored streaming windows, the end of the last window containing impressions is used as a conservative last-impression bound, adding up to 300 seconds of extra waiting.

These are campaign-level evaluations. We do not compare conversions in one five-minute window to that window's clicks as if they were the same cohort. The observed CVR remains an event-count proxy; delayed conversions can cross periods and sampled records may omit parts of the journey. Grace does not guarantee complete attribution or observation. CTR is immediately evaluable once its minimum sample is reached.

## States and evidence

Every campaign gets all three evaluations:

- `insufficient_data`: the rule's minimum impression/click count has not been reached.
- `pending`: enough clicks exist, but the conversion grace period is not complete.
- `active`: the eligible, ready campaign meets the rule's trigger.
- `clear`: the eligible, ready campaign does not meet the trigger.

`active` is true only for the active state. Stored rows include the campaign metrics, recalculated CTR/CVR, observed value, minimum count, threshold, event-time cutoff, grace, conversion maturity and a short suggested area for review. An alert identifies a reason to investigate; it does not diagnose causation or automatically change campaign budgets.

## Historical execution

Run from the repository root with Java 21 and sbt:

```sh
sbt "runMain GenerateAlerts"
python3 scripts/validate_alerts.py
```

Default input is the real `dataset/campaign_events.jsonl`, and output is `analytics-output/alerts/` (Spark JSON parts). Historical metrics and the observation cutoff are derived from that same event file. The command rejects empty/invalid events through the shared reader.

To export and upsert MongoDB evaluations:

```sh
sbt "runMain GenerateAlerts dataset/campaign_events.jsonl analytics-output --store"
```

Defaults: `MONGO_URI=mongodb://localhost:27018`, `MONGO_DATABASE=campaigniq`. The command initializes the existing C06 collection/index design. `StoreAnalytics` remains the C06 historical/benchmark importer; use `GenerateAlerts ... --store` for alert storage.

## Evaluation of C07 results

After C07 has written an internally consistent set of windows for the selected dataset namespace:

```sh
sbt "runMain StreamingAlerts DATASET_NAMESPACE OBSERVED_THROUGH_EVENT_SECONDS"
```

Pass the upstream event-time observation cutoff explicitly. It must describe the same processed input as the stored metrics. It is not the computer's current Unix timestamp. The runner sums impression/click/conversion counts and costs by campaign on MongoDB, then evaluates that campaign snapshot. Unique-user estimates are not summed. An empty namespace produces zero alert rows.

For example, in an integration callback, complete C07 writes first, obtain the upstream cutoff for that input, then evaluate the stored namespace. Run one evaluator at a time per namespace. Do not evaluate midway through an incomplete or failed C07 batch: MongoDB reads across windows are not a whole-batch transactional snapshot. This runner is explicit/on-demand; it does not install a background scheduler or infer an unknown observation cutoff. Shahd's Kafka reader and watermark/cutoff handoff remain upstream integration work.

Programmatic API:

```scala
val metrics = AlertStorage.streamingCampaigns(spark, namespace, mongoConfig)
val evaluations = AlertRules.evaluate(metrics, observedThroughSeconds, AlertConfig.fromEnv())
AlertStorage.write(evaluations, mongoConfig)
```

For `AlertRules.evaluate`, provide one complete row per `(dataset_id, source, campaign)`, with nonnegative integral impressions/clicks/conversions and an integral `last_impression_seconds`. The latter must be present when impressions > 0. Rates are recalculated rather than trusted from callers. Missing fields, invalid metrics, invalid thresholds and duplicate campaign identities are rejected.

## Persistence and clearing

Logical identity remains `(dataset_id, source, campaign, rule)`. Historical and streaming sources are separate. Write all states, including inactive ones: when a condition improves, its existing active document becomes clear instead of leaving a stale active alert behind.

MongoDB update pipelines preserve `_id` and apply an evaluation only if its observation cutoff is at least the stored cutoff. Deterministic retries do not create duplicate logical alerts; older cutoffs cannot resurrect an alert cleared by a newer evaluation. At an equal cutoff, reevaluation is allowed so threshold changes or completed conversion data can update the state. Use a single ordered evaluator per namespace and do not replay conflicting equal-cutoff snapshots. This is current-state storage, not an immutable alert audit history. Writes use bounded bulks of 512 and failures propagate; there is no whole-run transaction or email/message delivery.

## Real-data verification

```sh
TEST_MONGO=true \
MONGO_URI=mongodb://127.0.0.1:27028 \
MONGO_DATABASE=campaigniq_c08_test \
sbt "Test / runMain AlertChecks"
```

Tests require an isolated database name containing `test` and use unique namespaces. They preserve test rows for inspection and do not drop databases.

The real 14,132 events produce 1,911 evaluations for 637 campaigns under defaults: 8 active low-CTR rules, 12 active low-observed-CVR rules and 22 active zero-conversion rules. These are rule evaluations and can overlap on the same campaign. `scripts/validate_alerts.py` independently reconstructs every rule state from the raw real event file using Python's standard library.

Additional verified cases: exact rate-threshold boundary, minimum-count eligibility, null rates, conversion-grace suppression, invalid threshold/duplicate rejection, MongoDB retry idempotence, active-to-clear replacement, stale-cutoff rejection, actual C07 window writes followed by C08 campaign evaluation, and empty source namespaces.

Evidence: `docs/evidence/C08_alert_oracle.json` and `C08_integration_validation.txt`. Local integration used Spark 4.0.1, Java 21.0.12.1 and MongoDB 8.2.9. No live advertising platform, Kafka source or dashboard was required or exercised by C08 tests.
