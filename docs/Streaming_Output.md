# Streaming metrics output

With `STREAM_SINK=parquet`, `CampaignIQStreaming` writes finalized five-minute campaign windows to a durable
Parquet dataset. The default path is `output/metrics/<source>`; set
`STREAM_OUTPUT_PATH` to choose another root. Metrics use append mode and are
published after the ten-minute event-time watermark closes a window. The
`unique_impression_users` column counts the approximate distinct audience with
an impression in that campaign window.

The default checkpoint root is `checkpoints`; set `STREAM_CHECKPOINT_PATH` to a
deployment-owned persistent location. Keep the same source, input, output path,
and checkpoint path when restarting a query. Spark's file sink uses its commit
log with the checkpoint to avoid publishing the same micro-batch twice on
restart. To start a separate logical run, use fresh checkpoint and output
locations. These paths are runtime state and are ignored by Git.

Example local file run:

```powershell
$env:STREAM_SOURCE = "file"
$env:STREAM_INPUT_PATH = "dataset/stream-input"
$env:STREAM_CHECKPOINT_PATH = "checkpoints"
$env:STREAM_OUTPUT_PATH = "output/metrics"
sbt "runMain CampaignIQStreaming"
```

The output can be read by Spark with `spark.read.parquet("output/metrics/file")`.
Kafka now defaults to the MongoDB sink, which writes live window updates and
refreshes alerts for the dashboard. File mode retains the Parquet default.
See [Live pipeline setup and validation](Live_Pipeline.md) for namespace,
checkpoint, MongoDB and end-to-end test configuration.
