# CampaignIQ

Real Criteo campaign ingestion and historical analytics using Scala, Spark, Kafka and MongoDB.

- [Dataset and ingestion setup](docs/Dataset_Setup.md)
- [Infrastructure setup](docs/A10_Infrastructure_Setup.md)
- [Tasbeeh's C01–C08 analytics and MongoDB integration](docs/C_Analytics_Runbook.md)

```sh
sbt "runMain HistoricalAnalysis" "runMain DistinctBenchmark"
python3 scripts/validate_analytics.py
```

Use Java 21 and sbt. The shared real dataset is included. C06 can import the generated batch results into MongoDB with `sbt "runMain StoreAnalytics"`.

Current branch scope is C01–C08. [C07 Spark–MongoDB sink and hookup instructions](docs/C07_Spark_MongoDB_Integration.md) include real-data retry and checkpoint-restart tests. [C08 rule-based alerts](docs/C08_Rule_Based_Alerts.md) support historical data and stored streaming metrics; the dashboard remains deferred.
