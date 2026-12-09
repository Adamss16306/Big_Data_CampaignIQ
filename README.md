# CampaignIQ

Real Criteo campaign ingestion and historical analytics using Scala, Spark, Kafka and MongoDB.

- [Dataset and ingestion setup](docs/Dataset_Setup.md)
- [Infrastructure setup](docs/A10_Infrastructure_Setup.md)
- [Tasbeeh's C01–C06 analytics and MongoDB collection setup](docs/C_Analytics_Runbook.md)

```sh
sbt "runMain HistoricalAnalysis" "runMain DistinctBenchmark"
python3 scripts/validate_analytics.py
```

Use Java 21 and sbt. The shared real dataset is included. C06 can import the generated batch results into MongoDB with `sbt "runMain StoreAnalytics"`.

Current branch scope is C01–C06. Streaming integration, alert rules and the dashboard are deferred.
