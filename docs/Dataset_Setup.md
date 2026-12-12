# Criteo Dataset — Setup and Execution

## Requirements

- Java 21 (tested with Temurin)
- sbt 1.11.7
- Scala 2.13.16
- Apache Spark SQL 4.0.1

Scala and Spark dependencies are resolved automatically through sbt.

## Dataset Setup

Download and decompress the TSV from the [Criteo Attribution Dataset](https://huggingface.co/datasets/criteo/criteo-attribution-dataset/blob/main/criteo_attribution_dataset.tsv.gz).

Keep the full dataset local. Do not commit it to Git.

The default dataset path is `dataset/criteo_attribution_dataset.tsv`.

Alternatively, configure the dataset path using the `CRITEO_DATASET_PATH` environment variable.

## Windows (PowerShell)

Run from the repository root:

```powershell
$env:JAVA_OPTS = "-Xms512m -Xmx2g"
$env:CRITEO_DATASET_PATH = "C:/path/to/criteo_attribution_dataset.tsv"

Test-Path $env:CRITEO_DATASET_PATH

sbt compile
```

Replace the example path with the actual dataset path. `Test-Path` should return `True`.

## Linux/macOS

```bash
export JAVA_OPTS="-Xms512m -Xmx2g"
export CRITEO_DATASET_PATH="/path/to/criteo_attribution_dataset.tsv"

sbt compile
```

Environment variables are session-specific.

Linux/macOS commands have not yet been tested by the team.

## Optional Spark Configuration

| Environment Variable | Default | Purpose |
|---|---|---|
| `SPARK_MASTER` | `local[2]` | Local execution with two worker threads |
| `SPARK_SHUFFLE_PARTITIONS` | `400` | Number of shuffle partitions |
| `SPARK_MAX_PARTITION_BYTES` | `32m` | Maximum file partition size setting |
| `CRITEO_DATASET_PATH` | `dataset/criteo_attribution_dataset.tsv` | Input dataset path |

The default settings were selected to reduce memory pressure during local execution. Team members can adjust them according to their hardware.

## Running the Modules

### A01 — Dataset Exploration

```bash
sbt "runMain DatasetExplorer"
```

Detailed documentation: [A01 EDA Report](A01_EDA_Report.md).

### A02 — Dataset Cleaning and Validation

```bash
sbt "runMain DatasetCleaner"
```

Detailed documentation: [A02 Cleaning Report](A02_Cleaning_Report.md).

### A03 — Shared Dataset Sampling

```bash
sbt "runMain DatasetSampler"
```

Output: `dataset/criteo_sample.tsv`

The generated sample contains 10,000 clean real records
and all 22 original columns.

Team members can use the shared sample directly without
downloading the full dataset or rerunning the sampler.

Detailed documentation:
[A03 Sampling Report](A03_Sampling_Report.md).

Both modules preserve the original dataset without modifying it.
### A04 — Event Transformation

```bash
sbt "runMain EventTransformer"
```

Default input: `dataset/criteo_sample.tsv`

Output: `dataset/campaign_events.jsonl`

The shared sample generates 14,132 JSON events.

Team members can use the generated JSON Lines file
directly for development and integration testing.

Detailed documentation:
[A04 Event Transformation Report](A04_Event_Transformation_Report.md).

## Infrastructure Setup

For Kafka and MongoDB configuration and setup instructions, see:

- [A05 - Docker Setup](A05_Docker_Setup_Report.md)
- [A06 - Kafka Topic Setup](A06_Kafka_Topic_Report.md)