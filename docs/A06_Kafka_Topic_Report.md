# A06 — Create campaign_events Kafka Topic

## 1. Objective

Create a Kafka topic for publishing and consuming CampaignIQ JSON events.

## 2. Topic Configuration

| Setting | Value |
|---|---|
| Topic Name | campaign_events |
| Partitions | 3 |
| Replication Factor | 1 |
| Broker ID | 1 |
| Host Bootstrap Server | localhost:9092 |
| Internal Bootstrap Server | kafka:29092 |

## 3. Topic Creation

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic campaign_events --partitions 3 --replication-factor 1
```

The if-not-exists option allows the creation command to be repeated without failing solely because the topic already exists.

## 4. Topic Validation

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list
```

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic campaign_events
```

## 5. Execution Results

| Partition | Leader | Replicas | ISR |
|---|---:|---:|---:|
| 0 | 1 | 1 | 1 |
| 1 | 1 | 1 | 1 |
| 2 | 1 | 1 | 1 |

- Topic creation: Successful.
- Topic listing: Successful.
- Partition count: Verified.
- Replication factor: Verified.

Execution date: December 4, 2026.

## 6. Design Decisions

- Three partitions support parallel event processing.
- Replication factor is set to one because the development environment contains a single Kafka broker.
- Explicit topic creation is used instead of automatic topic creation.
- The topic name follows the CampaignIQ project proposal.

## 7. Limitations

- Single-broker deployment does not provide broker-level fault tolerance.
- Event ordering is guaranteed within individual partitions, not globally across all partitions.
- Producer and consumer integration tests remain pending.

## 8. Next Steps

- Implement the Scala Kafka producer.
- Publish events from `dataset/campaign_events.jsonl`.
- Implement configurable event replay.
- Integrate with Spark Structured Streaming.

## 9. Conclusion

The campaign_events topic was successfully created and validated with three partitions and a replication factor of one.