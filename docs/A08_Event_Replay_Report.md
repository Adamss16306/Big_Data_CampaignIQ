# A08 — Implement Configurable Event Replay

## 1. Objective

Simulate continuous event arrival by publishing real CampaignIQ events to Kafka at a configurable rate.

## 2. Implementation File

`src/main/scala/KafkaEventProducer.scala`

The existing Kafka producer was extended to support controlled event replay without introducing a separate producer implementation.

## 3. Replay Modes

| Mode | Description |
|---|---|
| Fast Mode | Publishes events without intentional delays. |
| Replay Mode | Publishes events according to a configurable target rate. |

## 4. Configuration

| Environment Variable | Default Value |
|---|---|
| KAFKA_REPLAY_ENABLED | false |
| KAFKA_EVENTS_PER_SECOND | 50 |

The existing input path, topic, bootstrap server, and maximum event configurations remain supported.

## 5. Replay Timing Design

The replay interval is calculated using:

`intervalNanos = 1,000,000,000 / eventsPerSecond`

At 50 events per second, the nominal interval between events is 20 milliseconds.

The initial implementation used relative sleep intervals. However, scheduling delays and processing overhead could accumulate between successive events.

The improved implementation uses:

- `System.nanoTime()` for monotonic timing.
- `LockSupport.parkNanos()` for waiting.
- Absolute scheduled deadlines.
- Fixed interval increments to reduce accumulated timing drift.

Original event timestamps are preserved during replay.

## 6. Running Replay Mode

```powershell
$env:KAFKA_TOPIC = "campaign_events_test"
$env:KAFKA_REPLAY_ENABLED = "true"
$env:KAFKA_EVENTS_PER_SECOND = "50"
$env:KAFKA_MAX_EVENTS = "500"

sbt "runMain KafkaEventProducer"
```

The test topic must be created before running the producer.

## 7. Experimental Results

Execution date: December 5, 2026.

| Metric | Initial Implementation | Improved Implementation |
|---|---:|---:|
| Target Rate | 50 | 50 |
| Submitted Events | 500 | 500 |
| Successful Events | 500 | 500 |
| Failed Events | 0 | 0 |
| Duration (seconds) | 16.98 | 10.25 |
| Throughput (events/sec) | 29.45 | 48.76 |
| Target Rate Achievement | 58.90% | 97.52% |
| Target Rate Error | 41.10% | 2.48% |

## 8. Performance Improvement

- Throughput increased by approximately 65.57%.
- Execution duration decreased by approximately 39.63%.
- All submitted events were successfully acknowledged in both tests.

The improved implementation achieved an average publishing throughput close to the configured target rate.

## 9. Testing Isolation

The `campaign_events_test` topic was used to isolate replay experiments from the main `campaign_events` topic.


### Kafka Offset Verification

| Partition | End Offset |
|---|---:|
| 0 | 90 |
| 1 | 366 |
| 2 | 44 |
| Total | 500 |

The observed end offsets match the 500 successfully
published events in the recreated test topic.

## 10. Limitations

- Replay uses a fixed target rate rather than original inter-event time intervals.
- Actual throughput depends on operating system scheduling and Kafka performance.
- Deadline-based scheduling may produce short bursts when compensating for delays.
- Global event ordering across Kafka partitions is not guaranteed.
- Repeated executions may publish duplicate events.
- Results are based on preliminary 500-event tests.
- Additional replay rates, larger workloads, and Spark integration require further testing.

## 11. Conclusion

Configurable event replay was successfully implemented. The improved scheduling approach achieved 48.76 events per second against a target of 50 events per second, with zero publishing failures.

The implementation is ready for broader producer and replay validation in A09.