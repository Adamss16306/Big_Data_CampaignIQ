# PR #3 â€” Review Fixes Report

**Branch:** Adam
**Reviewed commit:** 91428df
**Date:** December 12, 2026
**Reviewers:** Tasbeeh and Shahd

## 1. Review Findings

Two issues were identified during the peer review:

- Empty and whitespace-only JSONL inputs were incorrectly reported as successful Kafka publishing operations.
- Running Spark within the sbt JVM caused a Hadoop shutdown-hook NoSuchFileException during the review.

## 2. Implemented Fixes

### Empty Input Validation

Updated `KafkaEventProducer.scala` to reject inputs containing no non-empty events using `Iterator.hasNext`.

The validation preserves iterator-based processing without loading the entire input file into memory.

### Spark Execution Isolation

Added the following setting to `build.sbt`:

```scala
Compile / run / fork := true
```

Applications now execute in a separate JVM.

## 3. Regression Testing

| Test | Observed Result | Status |
|---|---|---|
| Compilation | Completed in 13 seconds | PASS |
| Fork configuration | true | PASS |
| Empty JSONL | Rejected, exit code 1 | PASS |
| Whitespace-only JSONL | Rejected, exit code 1 | PASS |
| Valid Kafka input | 100 successful, 0 failed | PASS |
| Kafka offset verification | 94 + 0 + 6 = 100 | PASS |
| Event transformation | 14,132 events generated | PASS |
| Invalid event count | 0 | PASS |
| SHA-256 comparison | Identical before and after | PASS |
| Spark shutdown | Exit code 0; previous exception not observed | PASS |

## 4. Event Transformation Results

| Metric | Value |
|---|---:|
| Clean input records | 10,000 |
| Impression events | 10,000 |
| Click events | 3,615 |
| Conversion events | 517 |
| Total events | 14,132 |
| Invalid events | 0 |
| Output file size | 4,590,004 bytes |
| Execution time | 94 seconds |

Original and regenerated JSONL SHA-256:

```text
F8098FFF38C2D005433C9348EF557B31C4324B5EE81BA7CBC33D929B25EDE629
```

The regenerated file was byte-for-byte identical to the original local file.

## 5. Kafka Publishing Results

A dedicated test topic, `campaign_events_review_test`, was used to avoid modifying the main campaign topic.

- Submitted events: 100
- Successful events: 100
- Failed events: 0
- Duration: 0.41 seconds
- Observed throughput: 244.58 events/second
- Exit code: 0

## 6. Limitations and Follow-up

- Regression tests were executed manually.
- Automated regression tests remain a recommended follow-up.
- The full replay, throughput and payload integrity suites were not rerun as part of these fixes.
- Global ordering across Kafka partitions is not guaranteed.
- Repeated producer executions may publish duplicate events.
- Shared Kafka-to-Spark-to-MongoDB integration, watermark and restart testing remain pending.
- The forked JVM may require separate memory configuration for full-dataset processing.

## 7. Conclusion

Both peer-review findings were addressed and passed the targeted manual regression tests. The generated dataset remained unchanged.

The changes are ready for peer re-review before merging.
