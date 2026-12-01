## A01 — Criteo dataset exploration

### Requirements

- Java 21 (tested with Temurin)
- sbt 1.11.7 (project version)
- Scala 2.13.16 and Spark SQL 4.0.1 (resolved through sbt)

### Dataset setup

Download and decompress the TSV from the [Criteo Attribution Dataset](https://huggingface.co/datasets/criteo/criteo-attribution-dataset/blob/main/criteo_attribution_dataset.tsv.gz). Keep the full dataset local; do not commit it to Git.

The default input path is `dataset/criteo_attribution_dataset.tsv`, relative to the project working directory. Alternatively, set `CRITEO_DATASET_PATH` to the actual local file path. A command-line argument, if supplied, takes precedence over the environment variable.

### Run on Windows (PowerShell)

From the repository root:

```powershell
$env:JAVA_OPTS = "-Xms512m -Xmx2g"
$env:CRITEO_DATASET_PATH = "C:/path/to/criteo_attribution_dataset.tsv"
Test-Path $env:CRITEO_DATASET_PATH
sbt compile
sbt run
```

Replace the example path with your actual path. `Test-Path` should return `True`. Environment variables are session-specific.

### Run on Linux/macOS (shell)

```bash
export JAVA_OPTS="-Xms512m -Xmx2g"
export CRITEO_DATASET_PATH="/path/to/criteo_attribution_dataset.tsv"
sbt compile
sbt run
```

The Linux/macOS commands are provided for portability but have not yet been tested by the team.

### Optional Spark configuration

| Environment variable | Default | Purpose |
|---|---|---|
| SPARK_MASTER | local[2] | Local Spark execution with two worker threads |
| SPARK_SHUFFLE_PARTITIONS | 400 | Number of shuffle partitions |
| SPARK_MAX_PARTITION_BYTES | 32m | Maximum file partition size setting |
| CRITEO_DATASET_PATH | dataset/criteo_attribution_dataset.tsv | Input TSV path |

For example, on a machine with sufficient available memory, PowerShell users may set `$env:SPARK_MASTER = "local[4]"` before running. More parallelism may increase memory pressure. The defaults were selected for a memory-constrained local run.

### Implementation and results

- `src/main/scala/CriteoSchema.scala`: explicit 22-column input schema.
- `src/main/scala/DatasetExplorer.scala`: missing values, sentinels, duplicate rows, conversion identity, timestamps, descriptive statistics and logical consistency checks.
- [EDA_Report.md](EDA_Report.md): measured findings and recommendations for cleaning and sampling.

A successful run prints `===== Dataset Exploration Completed =====`. The full analysis is read-only and does not create a cleaned dataset. The tested run processed 16,469,104 rows and took approximately six minutes on one development machine; runtime varies by hardware and configuration.
