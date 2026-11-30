# CampaignIQ

**Simulated Real-Time Marketing Campaign Intelligence**

Big Data Engineering | Fall 2026 | An-Najah National University

**Status:** Under development  
**Target submission:** December 10, 2026

## Overview

CampaignIQ replays historical advertising events as a simulated real-time stream, monitors campaign performance, highlights potential underperformance through rule-based alerts, and presents results through an interactive dashboard. It also evaluates approximate distinct-user counting against exact counting.

## Architecture

```mermaid
flowchart TD
    D[Criteo Dataset] --> C[Shared Clean Dataset]
    C --> E[Real JSON Events]
    E --> P[Scala Producer]
    P --> K[Kafka: campaign_events]
    K --> S[Spark Structured Streaming]
    S --> W[5-minute Windows, Metrics and HLL]
    C --> B[Spark SQL Batch Analysis]
    C --> H[Exact vs Approximate Benchmark]
    W --> M[(MongoDB)]
    B --> M
    H --> M
    M --> A[Rule-based Alerts]
    A --> M
    M --> U[Streamlit Dashboard]
```

## Dataset and development approach

[Download Criteo Attribution Modeling Dataset](https://huggingface.co/datasets/criteo/criteo-attribution-dataset/blob/main/criteo_attribution_dataset.tsv.gz)

The dataset contains approximately 16.5 million historical ad impressions, anonymized user and campaign IDs, timestamps, click and conversion information, and transformed cost-related variables.

All members first understand the dataset together and agree on schemas and metric definitions. Adam prepares one reproducible clean sample that everyone uses to develop their modules in parallel. No mock datasets or duplicate data-cleaning implementations are required.

| Stage | Target size |
|---|---|
| Initial development | 10,000 real records |
| Integration testing | Approximately 50,000 derived events |
| Final demo | 50,000–100,000 derived events |
| Offline benchmark | Larger samples as resources permit |

The producer replays events chronologically at a configurable target rate of 20–50 events per second. Conversion events must be emitted separately at their recorded conversion timestamps. The number of derived events may differ from the number of source records.

This is simulated streaming, not a live advertising feed. Cost-related fields are relative indicators, not actual spend or verified ROI.

## Technology stack

| Technology | Purpose |
|---|---|
| Scala and sbt | Producer and Spark applications |
| Apache Kafka | Event transport |
| Spark Structured Streaming | Event-time processing and aggregation |
| Spark SQL / DataFrames | Data preparation and historical analysis |
| HyperLogLog++ | Approximate distinct counting |
| MongoDB | Persistent metrics, alerts and benchmark results |
| Python, PyMongo, Streamlit, Plotly | Dashboard and visualization |
| Docker Compose | Shared infrastructure |
| GitHub and Trello | Collaboration and project management |

Verify compatible dependency versions during setup. Elasticsearch, machine learning and a separate web backend are outside the core scope.

## Team responsibilities and tasks

All dates below are in 2026. Internal task deadlines are normally 8 PM Palestine time.

### Adam Fatayer — Data Engineering & Infrastructure

**Branch:** `Adam`  
**Input:** Raw dataset.  
**Output:** Shared clean sample, real event files, Kafka producer and infrastructure.

| ID | Task | Due |
|---|---|---|
| A01 | Explore Criteo dataset | Nov 30 |
| A02 | Clean and validate dataset | Dec 1 |
| A03 | Prepare shared real data sample | Dec 1 |
| A04 | Transform records into JSON events | Dec 2 |
| A05 | Set up Kafka and MongoDB using Docker | Dec 2 |
| A06 | Create and test campaign_events topic | Dec 2 |
| A07 | Implement Scala Kafka producer | Dec 3 |
| A08 | Implement chronological, configurable event replay | Dec 4 |
| A09 | Test producer and replay | Dec 5 |
| A10 | Document infrastructure | Dec 7 |

### Shahad Abu Kishk — Real-Time Stream Processing

**Branch:** `Shahd`  
**Input:** Real JSON event files and Kafka events.  
**Output:** Verified campaign/window aggregates.

| ID | Task | Due |
|---|---|---|
| B01 | Set up Spark Structured Streaming | Dec 1 |
| B02 | Read shared real event files | Dec 2 |
| B03 | Implement Kafka event source | Dec 3 |
| B04 | Parse and validate JSON events | Dec 2 |
| B05 | Implement five-minute event-time windows | Dec 4 |
| B06 | Implement watermarking | Dec 5 |
| B07 | Calculate campaign metrics | Dec 5 |
| B08 | Implement HyperLogLog | Dec 6 |
| B09 | Implement checkpointing and output | Dec 6 |
| B10 | Validate streaming against real batch results | Dec 7 |

Reuse processing logic between the real-file source and the final Kafka source.

### Tasbeeh Ismaeel — Batch Analytics, Storage & Dashboard

**Branch:** `Tasbeeh`  
**Input:** Shared real dataset and streaming aggregates.  
**Output:** Historical analytics, measured benchmark results, MongoDB storage, alerts and dashboard.

| ID | Task | Due |
|---|---|---|
| C01 | Implement Spark SQL historical analysis | Dec 2 |
| C02 | Calculate historical campaign metrics | Dec 3 |
| C03 | Implement exact distinct counting | Dec 3 |
| C04 | Implement HyperLogLog benchmark | Dec 4 |
| C05 | Evaluate benchmark performance | Dec 5 |
| C06 | Design MongoDB collections and indexes | Dec 4 |
| C07 | Implement Spark-MongoDB integration with Shahad | Dec 6 |
| C08 | Implement rule-based alerts | Dec 7 |
| C09 | Develop Streamlit dashboard | Dec 7 |
| C10 | Validate analytics and dashboard | Dec 8 |

Use real historical analysis results to develop the dashboard before streaming integration.

## Shared tasks

Track progress on the [CampaignIQ Trello board](https://trello.com/b/tgxnljwg/campainiq).

| ID | Task | Due |
|---|---|---|
| S01 | Agree architecture and understand dataset | Nov 30 |
| S02 | Define data contracts and shared real sample | Dec 1 |
| S03 | Agree metric definitions and alert rules | Dec 1 |
| S04 | Verify technology compatibility | Dec 1 |
| S05 | Confirm GitHub workflow | Nov 30 |
| S06 | Integrate complete pipeline incrementally | Dec 8 |
| S07 | End-to-end testing and code freeze | Dec 9 |
| S08 | Final report, presentation and submission | Dec 10 |

## Ten-day sprint

| Date | Milestone |
|---|---|
| Dec 1 | Shared clean sample and contracts ready |
| Dec 3 | First Kafka-to-Spark integration |
| Dec 6 | Core Kafka → Spark → MongoDB pipeline |
| Dec 7 | Core features complete |
| Dec 8 | Full integration and dashboard validation |
| Dec 9 | Regression tests, code freeze, report and demo rehearsal |
| Dec 10 | Final submission |

Aim for 3–4 focused hours per member daily and a 15-minute team check-in. Report blockers early. December 10 at noon is an internal submission target, not a verified official deadline.

## Proposed data contracts

Finalize these interfaces together before implementation.

### Raw event

| Field | Meaning |
|---|---|
| event_id | Stable unique string identifier |
| event_type | impression or conversion |
| campaign_id | Anonymized campaign identifier |
| uid | Anonymized user identifier |
| event_time | Recorded timestamp consistently represented in UTC |
| click | 0/1 on impression events; absent or zero on conversions |

### Aggregated metrics

Fields: `campaign_id`, `window_start`, `window_end`, `impressions`, `clicks`, `conversions`, `unique_users`, `ctr`, `cvr`.

Use integer counts and numeric percentage rates. Undefined rates should be null when the denominator is zero. Use campaign ID and window boundaries as the storage identity.

### Benchmark results

Fields: `campaign_id`, `exact_count`, `approximate_count`, `relative_error_pct`, `exact_time_ms`, `approximate_time_ms`, and measured resource-use fields with documented units.

## Metrics and alerts

| Metric | Definition |
|---|---|
| Impressions | Count impression events |
| Clicks | Sum click flags on impressions |
| Conversions | Count observed conversion events |
| CTR | 100 × clicks / impressions |
| CVR proxy | 100 × observed conversions / clicks |
| Unique users | Estimated distinct impression users per campaign/window |

Window-level CVR is a proxy, not a true attributed conversion rate for the same click cohort. Conversions may occur in later windows. Do not sum distinct estimates across windows as globally unique users.

Proposed configurable alert: at least 100 clicks and CVR proxy below 3%. These are illustrative thresholds to agree on, not validated industry benchmarks. Label alerts as potential underperformance and account for delayed conversions.

## HyperLogLog evaluation

Shahad uses Spark approximate distinct aggregation for streaming. Tasbeeh compares exact and approximate counting in batch:

```scala
countDistinct("uid")
approx_count_distinct("uid")
```

Compare the same impression-user population, grouping, dataset size and execution conditions. Measure actual cardinality, relative error, execution time and available memory/resource metrics using comparable caching and warm-up conditions.

Relative error (%) = 100 × abs(approximate − exact) / exact, when exact is nonzero.

Report measured results only; do not assume approximate counting is always faster.

## MongoDB and dashboard

Proposed database: `campaigniq`.

| Collection | Purpose |
|---|---|
| campaign_metrics | Streaming window aggregates |
| historical_metrics | Batch analysis |
| campaign_alerts | Rule-based alerts |
| benchmark_results | Measured comparison results |

Use unique indexes and idempotent upserts to prevent duplicate aggregates on retries. Coordinate the sink with the streaming module using a compatible connector or `foreachBatch`.

The dashboard will display overview KPIs, campaign filters, trends, alerts and HLL benchmark results.

## Proposed repository structure

This is the intended layout, not a claim that implementation files already exist.

```text
Big_Data_CampaignIQ/
├── ingestion/          # Adam
├── streaming/          # Shahad
├── batch/              # Tasbeeh
├── storage/            # Tasbeeh
├── dashboard/          # Tasbeeh
├── contracts/          # Shared schemas
├── data/               # Local real data
├── tests/              # Integration and validation
├── docs/               # Report and run instructions
├── docker-compose.yml
├── .gitignore
└── README.md
```

Do not commit large datasets, credentials, checkpoints, build artifacts or local environments. Update `.gitignore` accordingly.

## GitHub workflow

| Branch | Responsibility |
|---|---|
| `main` | Stable tested release |
| `develop` | Integration and testing |
| `Adam` | Data engineering |
| `Shahd` | Stream processing |
| `Tasbeeh` | Analytics, storage and dashboard |

```mermaid
flowchart LR
    A[Adam] --> D[develop]
    S[Shahd] --> D
    T[Tasbeeh] --> D
    D --> M[main]
```

### Clone the repository

```bash
git clone https://github.com/Adamss16306/Big_Data_CampaignIQ.git
cd Big_Data_CampaignIQ
git fetch origin
git branch -a
```

Choose only your own branch:

```bash
git switch Adam
# OR: git switch Shahd
# OR: git switch Tasbeeh
```

### Start each work session

Make sure your working tree is clean before merging.

```bash
git status
git pull --ff-only
git fetch origin
git merge origin/develop
```

Resolve conflicts with the relevant teammate before pushing.

### Commit a completed task

Example for Tasbeeh:

```bash
git status
git add batch/
git diff --cached
git commit -m "feat(C01): implement Spark SQL analysis"
git push origin Tasbeeh
```

Use your own task ID, module path and branch.

### Pull requests

1. Open a PR from your personal branch into `develop`.
2. Include task ID, summary and test evidence.
3. Request teammate review, resolve conflicts and test.
4. Merge approved changes into `develop` and keep personal branches.
5. Synchronize personal branches with `develop` regularly.
6. After end-to-end validation, open a PR from `develop` into `main`.

Do not directly push feature code to `main` or force-push shared branches. Once this initial README is committed to `main`, synchronize it into `develop` before the first feature integration.

## Getting started

Install compatible Java, Scala/sbt, Spark, Docker and Python versions. Download the real dataset locally and finalize contracts. Exact dependency, build and startup commands will be documented as implementations become available.

## Definition of done

- [ ] Reproducible real-data cleaning and chronological event replay.
- [ ] Kafka receives real events at the configured target rate.
- [ ] Spark calculates verified five-minute metrics and handles late events.
- [ ] Checkpoint recovery and duplicate-safe MongoDB writes are tested.
- [ ] Historical SQL results and actual HLL benchmark evidence are available.
- [ ] Dashboard displays real metrics, filters, trends and alerts.
- [ ] Complete pipeline works on the agreed demo sample.
- [ ] Report, presentation and actual run instructions are ready.
- [ ] Tested `develop` branch is merged into `main` for submission.

---

Academic project — Big Data Engineering, An-Najah National University.
