# CampaignIQ

Real Criteo campaign event ingestion and analytics using Scala, Spark, Kafka and MongoDB.

- [Dataset and ingestion setup](docs/Dataset_Setup.md)
- [Infrastructure setup](docs/A10_Infrastructure_Setup.md)
- [Tasbeeh's C01–C10 analytics, dashboard and validation](docs/C_Analytics_Runbook.md)

Quick analytics run (Java 21 and sbt required):

```sh
sbt "runMain HistoricalAnalysis" "runMain DistinctBenchmark"
python3 scripts/validate_analytics.py
```

The repository includes the shared real sample; no mock data is used. See the analytics runbook for MongoDB storage and Streamlit startup. Live streaming hookup with Shahd remains pending; exported event windows are explicitly labelled as offline batch references.
