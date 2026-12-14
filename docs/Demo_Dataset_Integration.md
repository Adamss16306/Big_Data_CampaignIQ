# Active demo dataset

The project now uses Adam's final demo delivery (commit `fc7497685b053b95334fecf0c530648b23d277bb`):

- `dataset/criteo_demo.tsv`: 63,222 cleaned source records.
- `dataset/campaign_events_demo.jsonl`: 90,000 chronological events: 63,222 impressions, 23,516 clicks and 3,262 conversions.
- Event-file SHA-256: `0f7d6384aba983e48f10e563ee92abf5af38ccb03ea93890abae0344fa88bb7e`.

This is the final demonstration sample, not the full 16-million-record source.
The earlier files remain available as explicit regression fixtures; normal
producer, validator, historical analysis, alerts, benchmark and transformation
entry points default to the demo files. Historical reports retain their original
sample sizes and are not evidence of a complete 90,000-event streaming run.

## Batch analytics and dashboard exports

```sh
sbt 'runMain HistoricalAnalysis' 'runMain DistinctBenchmark' 'runMain GenerateAlerts'
python3 scripts/validate_analytics.py
python3 scripts/validate_alerts.py
MONGO_DATABASE=campaigniq_demo sbt 'runMain StoreAnalytics'
MONGO_DATABASE=campaigniq_demo sbt 'runMain GenerateAlerts dataset/campaign_events_demo.jsonl analytics-output --store'
```

The independent analytics validator checks the demo TSV against events, every
campaign/window result, rankings, undefined rates and measured HLL trials.
For separate output folders, pass that folder to all four batch entry points
and the validator's `--output` argument, and set dashboard `ANALYTICS_OUTPUT`.

## Isolated continuous replay

Use the endpoints for your own Kafka/MongoDB installation; the examples below
use the Docker Compose defaults. Create a new topic with one partition so the
chronological file has one ordered Kafka log. Keep topic, namespace, database
and checkpoint together; do not reuse the old development run's identity.

```sh
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_TOPIC=campaigniq-demo-90000
export MONGO_URI=mongodb://localhost:27018
export MONGO_DATABASE=campaigniq_demo
export STREAM_SOURCE=kafka STREAM_SINK=mongo
export STREAM_DATASET_ID=criteo-demo-90000-v1
export STREAM_CHECKPOINT_PATH=checkpoints/criteo-demo-90000-v1
export STREAM_AVAILABLE_NOW=false
export CRITEO_EVENTS_PATH=dataset/campaign_events_demo.jsonl
export KAFKA_MAX_EVENTS=90000 KAFKA_REPLAY_ENABLED=true KAFKA_EVENTS_PER_SECOND=50
```

After creating the topic, run the consumer and producer in separate terminals
with the same environment. Disabling the shared sbt server avoids its boot
socket collision when both processes start together:

```sh
sbt -Dsbt.boot.server=false -Dsbt.server.autostart=false 'runMain CampaignIQStreaming kafka'
# Other terminal:
sbt -Dsbt.boot.server=false -Dsbt.server.autostart=false 'runMain KafkaEventProducer'
```

Start the dashboard with the same MongoDB environment and locked Python
requirements. Select MongoDB / Streaming and enable refresh every ten seconds.
Historical and benchmark views use the same demo event-file fingerprint; the
streaming namespace is the identity of its separate continuous run.
At 50 events/second a single pass lasts about 30 minutes; the consumer remains
running after the finite source finishes. Do not loop the file into the same
namespace: repeated replays append additional events.

## Validation on December 14, 2026

The new TSV and JSONL were checked independently: all 90,000 event IDs are unique,
event times are chronological, and impression/click/conversion counts match the
TSV. Regenerated exports passed the existing independent Python oracle for all
672 campaigns and 64,024 windows, including exact/HLL comparisons and real trials.
The dashboard's historical totals are 63,222 / 23,516 / 3,262. Continuous replay
and automatic dashboard refresh are checked while the new source is running;
full streaming totals are only expected after the producer and consumer finish
processing all 90,000 events.

The independent alert oracle also passed every historical evaluation for the new
demo. WebKit verified all five dashboard workspaces, historical totals, and
automatic streaming refresh (impressions increased from 3,471 to 3,828 without
a refresh click). Streaming was still processing the file at that check.
