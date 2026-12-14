# A05 — Set Up Kafka and MongoDB Using Docker

## 1. Objective

Provide a reproducible local infrastructure for CampaignIQ using Docker Compose.

## 2. Infrastructure Configuration

| Component | Configuration |
|---|---|
| Docker Engine | 29.10.1 |
| Docker Compose | 5.8.1 |
| Apache Kafka | 4.0.1 |
| MongoDB | 8.0 |
| Kafka Mode | KRaft |
| Kafka Bootstrap Server | localhost:9092 |
| MongoDB URI | mongodb://localhost:27018 |
| Kafka Maximum JVM Heap | 512 MB |

Configuration file: `docker-compose.yml`

## 3. Design Decisions

- Use Kafka in KRaft mode without ZooKeeper.
- Use Docker Compose to manage both services.
- Use persistent named volumes for Kafka and MongoDB.
- Restrict published ports to the local machine.
- Configure health checks for both services.
- Disable automatic Kafka topic creation.
- Run Scala and Spark on the host machine during development.

## 4. Port Configuration

| Service | Host Port | Container Port |
|---|---:|---:|
| Kafka | 9092 | 9092 |
| MongoDB | 27018 | 27017 |

MongoDB uses host port 27018 to avoid conflicts with an existing local MongoDB installation on port 27017.

## 5. Starting the Infrastructure

```bash
docker compose config --quiet
docker compose up -d
docker compose ps
```

Wait until both containers report a healthy status.

## 6. Validation

Kafka:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list
```

MongoDB:

```bash
docker compose exec mongodb mongosh --quiet --eval "db.adminCommand('ping')"
```

Windows host connectivity:

```powershell
Test-NetConnection 127.0.0.1 -Port 9092
Test-NetConnection 127.0.0.1 -Port 27018
```

## 7. Execution Results

| Test | Result |
|---|---|
| Kafka container health | Healthy |
| MongoDB container health | Healthy |
| Kafka topic listing | Passed |
| MongoDB ping | { ok: 1 } |
| Kafka host TCP connectivity | Passed |
| MongoDB host TCP connectivity | Passed |

## 8. Resource Usage

Measured after container initialization:

| Component | Memory | CPU |
|---|---:|---:|
| Kafka | 420.1 MiB | 3.40% |
| MongoDB | 205.4 MiB | 2.01% |

Combined container memory usage: 625.5 MiB.

These measurements represent a single idle-state observation, not a workload benchmark.

## 9. Stopping the Infrastructure

```bash
docker compose stop
```

To remove containers and the project network while preserving named volumes:

```bash
docker compose down
```

## 10. Limitations

- Single Kafka broker.
- No production-level authentication or encryption.
- Local development configuration only.
- Persistent storage is configured but recovery after container recreation has not been independently tested.
- Host TCP connectivity has been verified; application-level producer and consumer integration remains pending.

## 11. Conclusion

Kafka and MongoDB were successfully deployed and validated on December 4, 2026. The infrastructure is ready for Kafka topic creation and application integration.