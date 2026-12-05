# E01 — Elasticsearch and Kibana Setup Report

## 1. Objective

Set up an independent Elasticsearch and Kibana environment for the CampaignIQ Information Retrieval (IR) extension without modifying the existing Big Data infrastructure.

## 2. Git Branch Strategy

- Development branch: `Adam-IR`
- Parent branch: `Adam`
- Starting commit: `91428df`
- Remote tracking branch: `origin/Adam-IR`

The IR extension is developed independently to preserve the team's existing MongoDB implementation.

## 3. Infrastructure Configuration

A separate Docker Compose file, `docker-compose.ir.yml`, was created with the project name `campaigniq-ir`.

| Service | Version | Host Port | Container Name |
|---|---|---|---|
| Elasticsearch | 8.17.0 | 9200 | campaigniq-elasticsearch |
| Kibana | 8.17.0 | 5601 | campaigniq-kibana |

### Elasticsearch Configuration

- Single-node deployment.
- Cluster name: `campaigniq-ir`.
- JVM heap: 1 GB.
- Container memory limit: 2 GB.
- Persistent Docker volume.
- Security disabled for local development.
- Localhost-only port binding.
- Automated health check.

### Kibana Configuration

- Same version as Elasticsearch.
- Connected through the internal Docker network.
- Node.js heap limit: 1024 MB.
- Container memory limit: 1.5 GB.
- Starts after Elasticsearch passes its health check.

## 4. Deployment Instructions

Validate the Docker Compose configuration:

```powershell
docker compose -f docker-compose.ir.yml config --quiet
```

Start the IR infrastructure:

```powershell
docker compose -f docker-compose.ir.yml up -d
```

Check container status:

```powershell
docker compose -f docker-compose.ir.yml ps
```

Monitor resource consumption:

```powershell
docker stats --no-stream
```

## 5. Connectivity and Health Tests

The following Elasticsearch REST API requests were executed successfully:

```powershell
curl.exe http://localhost:9200
curl.exe "http://localhost:9200/_cluster/health?pretty"
curl.exe "http://localhost:9200/_cat/nodes?v"
curl.exe "http://localhost:9200/_cat/indices?v"
```

### Cluster Health Results

| Metric | Observed Value |
|---|---|
| Cluster name | campaigniq-ir |
| Cluster status | Green |
| Elasticsearch version | 8.17.0 |
| Number of nodes | 1 |
| Number of data nodes | 1 |
| Active primary shards | 27 |
| Active shards | 27 |
| Unassigned shards | 0 |
| Pending tasks | 0 |
| Active shard percentage | 100% |
| Request timed out | False |

The index listing also confirmed the presence of automatically created internal alert indices.

No CampaignIQ application data was indexed during this task.

## 6. Resource Consumption

The following memory usage was observed after starting Elasticsearch and Kibana.

| Service | Memory Usage |
|---|---:|
| Elasticsearch | 1.634 GiB |
| Kibana | 613 MiB |
| Kafka | 531.7 MiB |
| MongoDB | 326.6 MiB |
| Total | Approximately 3.07 GiB |

Docker reported a total memory capacity of 7.61 GiB.

Elasticsearch used 81.69% of its configured container memory limit. A subsequent node information request reported 17% JVM heap usage.

These measurements represent initial operation rather than performance under an indexing workload.

## 7. Kibana Verification

Kibana was successfully accessed at:

http://localhost:5601

The Dev Tools Console was accessed at:

http://localhost:5601/app/dev_tools#/console

The following request was executed:

```http
GET /_cluster/health
```

The response confirmed:

- Cluster status: green.
- Active shards: 27.
- Unassigned shards: 0.
- Active shard percentage: 100%.

This verified successful communication between Kibana and Elasticsearch.

## 8. Existing Infrastructure Preservation

The original `docker-compose.yml` was not modified.

The existing Kafka and MongoDB containers remained running after deploying the IR infrastructure.

| Existing Service | Host Port |
|---|---:|
| Kafka | 9092 |
| MongoDB | 27018 |

The IR extension uses a separate Docker Compose project, network, and Elasticsearch storage volume.

## 9. Test Summary

| Test | Result |
|---|---|
| Independent Git branch creation | Passed |
| Docker Compose validation | Passed |
| Elasticsearch deployment | Passed |
| Kibana deployment | Passed |
| Elasticsearch REST API connectivity | Passed |
| Cluster health verification | Passed |
| Node information retrieval | Passed |
| Index listing | Passed |
| Kibana browser access | Passed |
| Kibana Dev Tools query execution | Passed |
| Existing infrastructure preservation | Passed |

## 10. Service Management

Stop only the IR services:

```powershell
docker compose -f docker-compose.ir.yml stop
```

Restart the IR services:

```powershell
docker compose -f docker-compose.ir.yml start
```

Remove the IR containers and network while retaining the named data volume:

```powershell
docker compose -f docker-compose.ir.yml down
```

Avoid using `down -v` unless permanent deletion of the Elasticsearch data volume is intended.

## 11. Limitations

- The deployment is intended for local development, not production.
- Authentication and TLS are disabled.
- The single-node deployment does not provide node-level fault tolerance.
- Resource consumption under application indexing workloads has not been evaluated.
- Persistent storage recovery has not been independently tested.
- Spark integration and connector compatibility have not yet been verified.
- Application-specific indices and mappings will be implemented in subsequent tasks.

## 12. Conclusion

Elasticsearch and Kibana were successfully deployed and verified as an independent infrastructure extension for CampaignIQ.

All infrastructure connectivity and health tests passed, while the existing Kafka and MongoDB services remained operational.

The environment is ready for application index and mapping design.

**Task: E01 — Set Up Elasticsearch and Kibana**

**Status: Completed**