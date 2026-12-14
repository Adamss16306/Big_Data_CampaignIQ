# A04 — Transform Records into JSON Events

## 1. Objective

Transform the shared clean Criteo dataset sample into structured JSON events suitable for Kafka publishing and Spark Structured Streaming.

## 2. Implementation

- Source file: `src/main/scala/EventTransformer.scala`
- Input: `dataset/criteo_sample.tsv`
- Output: `dataset/campaign_events.jsonl`
- Processing framework: Apache Spark DataFrames
- Output format: JSON Lines (one JSON event per line)

## 3. Event Generation Rules

| Event Type | Generation Rule | Event Time |
|---|---|---|
| Impression | One event per clean input record | Impression timestamp |
| Click | One event per record where click = 1 | Impression timestamp as a proxy |
| Conversion | One event per distinct composite conversion key | Recorded conversion timestamp |

The composite conversion key consists of:

- conversion_id
- uid
- conversion_timestamp

When multiple records share the same composite key, attributed records are preferred, followed by the latest impression timestamp.

## 4. Event Schema

| Field | Data Type | Description |
|---|---|---|
| event_id | String | Generated event identifier |
| event_type | String | impression, click, or conversion |
| event_time_seconds | Long | Original relative event time in seconds |
| event_time | Timestamp | UTC timestamp derived from relative seconds |
| time_source | String | Recorded time or proxy time indicator |
| uid | String | Anonymized user identifier |
| campaign | String | Campaign identifier |
| cost | Double | Relative impression cost, nullable |
| cpo | Double | Relative conversion cost indicator, nullable |
| conversion_id | String | Conversion identifier, nullable |
| attribution | Integer | Attribution indicator, nullable |

## 5. Design Decisions

- Reuse the A02 cleaning logic.
- Generate record fingerprints using SHA-256.
- Preserve exact duplicate source records using occurrence numbers.
- Reduce repeated conversion records using the composite conversion key.
- Use UTC consistently across processing components.
- Use the Unix Epoch as a fixed reference for relative timestamps.
- Assign cost only to impression events to avoid repeated cost aggregation.
- Preserve recorded conversion timestamps.
- Use explicit time-source indicators.
- Sort exported events chronologically, using event type order and event ID as tie-breakers.
- Export events into a single JSON Lines file.

## 6. Execution Results

| Metric | Result |
|---|---:|
| Clean input records | 10,000 |
| Impression events | 10,000 |
| Click events | 3,615 |
| Original conversion records | 518 |
| Conversion events | 517 |
| Total generated events | 14,132 |
| Invalid events under implemented checks | 0 |
| Saved events | 14,132 |
| File size | 4,590,004 bytes |
| Execution time | 146 seconds |

Execution date: December 4, 2026.

## 7. Event Time Range

- First event: 1970-01-01 00:03:57 UTC
- Last event: 1970-03-01 17:54:24 UTC

These timestamps represent relative dataset times mapped onto a fixed reference date. They are not the actual historical dates of the advertising activity.

## 8. Execution

Configure the environment as described in [Dataset Setup](Dataset_Setup.md).

Run:

```bash
sbt "runMain EventTransformer"
```

The default input is the shared 10,000-record sample.

An alternative input can be configured using the `CRITEO_EVENT_INPUT_PATH` environment variable or a command-line argument.

Running the transformer again replaces the existing output file.

## 9. Limitations

- Exact click timestamps are unavailable; impression timestamps are used as proxies.
- The composite conversion key is a dataset-derived identity assumption.
- Sampling may exclude other records associated with the same conversion.
- Conversion attribution is based on available sampled records.
- Cost and CPO values are relative indicators, not actual currency amounts.
- The exported file was reloaded and its record count verified, but complete round-trip content equality and event ID uniqueness were not independently tested.
- The event schema and attribution policy require agreement across team components.
- Full-scale transformation has not been tested.

## 10. Next Steps

- Set up Kafka and MongoDB using Docker Compose.
- Create the campaign_events Kafka topic.
- Implement the Scala Kafka producer.
- Implement configurable event replay.
- Integrate with Spark Structured Streaming.

## 11. Conclusion

The event transformation process successfully generated and exported 14,132 JSON events from 10,000 clean real dataset records. All generated events passed the implemented validation checks, and the exported record count matched the generated event count.