# A10 — Infrastructure Setup and Execution Guide

## 1. Overview

CampaignIQ uses Apache Kafka for event ingestion, Apache Spark for data processing, and MongoDB for data storage.

Docker Compose provides a reproducible local infrastructure environment for development and integration testing.

## 2. Prerequisites

- Git
- Java 21
- sbt 1.11.7
- Docker Desktop with Docker Compose
- Scala 2.13.16 (managed by sbt)
- Apache Spark 4.0.1 (managed by sbt)

## 3. Clone the Repository

```bash
git clone https://github.com/Adamss16306/Big_Data_CampaignIQ.git
cd Big_Data_CampaignIQ
```

During development, switch to the branch containing the required implementation. The Adam branch contains the dataset preparation and Kafka ingestion components.

```bash
git switch Adam
```

## 4. Infrastructure Configuration

The infrastructure is defined in `docker-compose.yml`.

| Service | Docker Image | Host Address | Docker Network Address |
|---|---|---|---|
| Kafka | apache/kafka:4.0.1 | localhost:9092 | kafka:29092 |
| MongoDB | mongo:8.0 | localhost:27018 | mongodb:27017 |

Kafka operates in KRaft mode without ZooKeeper.

MongoDB uses host port 27018 to avoid conflicts with locally installed MongoDB instances using port 27017.

Persistent Docker volumes:

- kafka_data
- mongodb_data

## 5. Start Infrastructure

Start Docker Desktop, then execute:

```bash
docker compose up -d
docker compose ps
```

Wait until both services report a healthy status.

### Verify Kafka

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list
```

### Verify MongoDB

```bash
docker compose exec mongodb mongosh --quiet --eval "db.adminCommand('ping')"
```

Expected MongoDB response:

```text
{ ok: 1 }
```

## 6. Create the Main Kafka Topic

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic campaign_events --partitions 3 --replication-factor 1
```

Topic configuration:

| Property | Value |
|---|---|
| Topic | campaign_events |
| Partitions | 3 |
| Replication Factor | 1 |

Verify the topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic campaign_events
```

## 7. Prepare Development Data

The shared development dataset contains 10,000 clean records extracted from the real Criteo Attribution Dataset.

| File | Purpose |
|---|---|
| dataset/criteo_sample.tsv | Historical batch analysis and event generation |
| dataset/campaign_events.jsonl | Kafka event replay |

Refer to [Dataset Setup](Dataset_Setup.md) for dataset download, cleaning, and sampling instructions.

To regenerate the JSONL event file from the shared sample:

```bash
sbt "runMain EventTransformer"
```

The generated development event file contains:

| Event Type | Count |
|---|---:|
| Impression | 10,000 |
| Click | 3,615 |
| Conversion | 517 |
| Total | 14,132 |

Event timestamps use a synthetic Unix epoch reference to preserve relative event timing. They do not represent actual calendar dates in 1970.

## 8. Compile the Project

```bash
sbt compile
```

## 9. Kafka Producer Configuration

Implementation:

`src/main/scala/KafkaEventProducer.scala`

| Environment Variable | Default Value |
|---|---|
| CRITEO_EVENTS_PATH | dataset/campaign_events.jsonl |
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 |
| KAFKA_TOPIC | campaign_events |
| KAFKA_MAX_EVENTS | 2147483647 |
| KAFKA_REPLAY_ENABLED | false |
| KAFKA_EVENTS_PER_SECOND | 50 |

The producer reads JSONL events sequentially and publishes each event as a Kafka message.

## 10. Run Streaming Replay

### Windows PowerShell

```powershell
$env:KAFKA_TOPIC = "campaign_events"
$env:KAFKA_REPLAY_ENABLED = "true"
$env:KAFKA_EVENTS_PER_SECOND = "50"
$env:KAFKA_MAX_EVENTS = "14132"

sbt "runMain KafkaEventProducer"
```

### Linux / macOS

```bash
export KAFKA_TOPIC=campaign_events
export KAFKA_REPLAY_ENABLED=true
export KAFKA_EVENTS_PER_SECOND=50
export KAFKA_MAX_EVENTS=14132

sbt "runMain KafkaEventProducer"
```

The producer simulates continuous event arrival while preserving original relative event timestamps.

For integration testing, coordinate with the Spark Structured Streaming consumer before starting replay.

Repeated producer executions append messages to Kafka and may introduce duplicate event IDs.

## 11. Inspect Kafka Messages

Check partition end offsets:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:29092 --topic campaign_events
```

Inspect five messages:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic campaign_events --from-beginning --max-messages 5 --timeout-ms 10000
```

End offsets represent partition positions and should not automatically be interpreted as current message counts when retention or previous publishing activity is involved.

## 12. Data Integrity Validation

Implementation:

`src/main/scala/KafkaEventValidator.scala`

Create a fresh test topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --topic campaign_events_validation --partitions 3 --replication-factor 1
```

If the topic already exists, use a new empty test topic instead.

Publish the complete development event file using Windows PowerShell:

```powershell
$env:KAFKA_TOPIC = "campaign_events_validation"
$env:KAFKA_REPLAY_ENABLED = "true"
$env:KAFKA_EVENTS_PER_SECOND = "50"
$env:KAFKA_MAX_EVENTS = "14132"

sbt "runMain KafkaEventProducer"
```

Run the validator:

```powershell
sbt "runMain KafkaEventValidator"
```

Expected validation results for the shared development sample:

| Metric | Expected Value |
|---|---:|
| Received Events | 14,132 |
| Unique Event IDs | 14,132 |
| Missing Events | 0 |
| Unexpected Events | 0 |
| Duplicate IDs | 0 |
| Invalid Events | 0 |
| Out-of-Order Events Within Partitions | 0 |

The validator compares the complete input file against the selected Kafka topic. It is intended for bounded test workloads.

## 13. Verified Replay Performance

Tests conducted on December 5, 2026:

| Target Rate | Actual Rate | Events | Failed |
|---:|---:|---:|---:|
| 20 | 20.00 | 500 | 0 |
| 35 | 34.96 | 500 | 0 |
| 50 | 48.76 | 500 | 0 |
| 50 | 49.99 | 14,132 | 0 |

The full development sample passed all implemented data integrity checks.

## 14. MongoDB Connection

For applications running on the host machine:

```text
mongodb://localhost:27018
```

For containers connected to the same Docker Compose network:

```text
mongodb://mongodb:27017
```

MongoDB connectivity was verified using a database ping. Application-level persistence requires separate integration testing.

## 15. Stop and Restart Infrastructure

Stop containers while preserving them:

```bash
docker compose stop
```

Restart stopped containers:

```bash
docker compose start
```

Remove containers and the Compose network while preserving named volumes:

```bash
docker compose down
```

Recreate infrastructure:

```bash
docker compose up -d
```

Do not use `docker compose down -v` unless permanent deletion of the project's Kafka and MongoDB volume data is intended.

## 16. Troubleshooting

| Problem | Recommended Action |
|---|---|
| Docker engine unavailable | Start Docker Desktop. |
| Kafka connection refused | Verify container health and port 9092. |
| MongoDB port conflict | Verify the host port mapping is 27018. |
| Kafka topic not found | Create the required topic before publishing. |
| Dataset file not found | Verify the input path or environment variable. |
| Unexpected duplicate events | Use a fresh test topic for validation. |
| Validator reports missing events | Ensure the complete input file was published. |
| Spark memory errors | Review JVM heap and Spark resource configuration. |

## 17. Limitations

- Infrastructure is intended for local development and demonstration.
- Kafka uses a single broker with replication factor 1.
- Kafka and MongoDB authentication are not configured.
- Global event ordering across Kafka partitions is not guaranteed.
- Fixed-rate replay does not reproduce original inter-event arrival intervals.
- Full dataset event transformation and replay have not been validated.
- Docker volume persistence across container recreation has not been independently tested.
- Linux and macOS execution commands are provided for portability but have not been independently tested.
- End-to-end Spark Streaming, watermark behavior, MongoDB persistence, and dashboard integration require separate validation.

## 18. Related Documentation

- [A01 — Dataset Exploration](A01_EDA_Report.md)
- [A02 — Dataset Cleaning](A02_Cleaning_Report.md)
- [A03 — Dataset Sampling](A03_Sampling_Report.md)
- [A04 — Event Transformation](A04_Event_Transformation_Report.md)
- [A05 — Docker Setup](A05_Docker_Setup_Report.md)
- [A06 — Kafka Topic](A06_Kafka_Topic_Report.md)
- [A07 — Kafka Producer](A07_Kafka_Producer_Report.md)
- [A08 — Event Replay](A08_Event_Replay_Report.md)
- [A09 — Producer and Replay Testing](A09_Producer_Replay_Testing_Report.md)
- [Dataset Setup](Dataset_Setup.md)

## 19. Conclusion

The CampaignIQ local infrastructure and Kafka ingestion pipeline have been implemented and tested using real Criteo development data.

The producer supports configurable event replay, and the complete 14,132-event development sample passed the implemented data integrity checks.

The infrastructure is ready for end-to-end integration testing with the remaining CampaignIQ components.