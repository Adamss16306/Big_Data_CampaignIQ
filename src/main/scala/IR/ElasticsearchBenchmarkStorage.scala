import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters._

object ElasticsearchBenchmarkStorage {

  def main(args: Array[String]): Unit = {

    /* Load benchmark storage configuration */

    val root = args.headOption.getOrElse("analytics-output-ir")

    val inputPath = sys.env.getOrElse(
      "CRITEO_EVENTS_PATH",
      "dataset/campaign_events_demo.jsonl"
    )

    val countsIndex = sys.env.getOrElse(
      "ELASTICSEARCH_BENCHMARK_COUNTS_INDEX",
      "campaigniq-benchmark-counts"
    )

    val trialsIndex = sys.env.getOrElse(
      "ELASTICSEARCH_BENCHMARK_TRIALS_INDEX",
      "campaigniq-benchmark-trials"
    )

    val config = SparkElasticsearchSink.Config()
    val datasetId = CampaignAnalytics.fingerprint(inputPath)

    val spark = CampaignAnalytics.session(
      "CampaignIQ Elasticsearch Benchmark Storage"
    )

    try {

      /* Read and validate completed benchmark exports */

      val counts = readExport(
        spark,
        s"$root/benchmark_counts"
      ).cache()

      val trials = readExport(
        spark,
        s"$root/benchmark_trials"
      ).cache()

      val countsKeys = Seq(
        "dataset_id",
        "run_id",
        "campaign"
      )

      val trialsKeys = Seq(
        "dataset_id",
        "run_id",
        "algorithm",
        "trial"
      )

      validate(counts, countsKeys, datasetId)
      validate(trials, trialsKeys, datasetId)

      val countsRun = getRunId(counts)
      val trialsRun = getRunId(trials)

      require(
        countsRun == trialsRun,
        "Benchmark exports belong to different runs"
      )

      val countsSize = counts.count()
      val trialsSize = trials.count()

      /* Store benchmark results in Elasticsearch */

      SparkElasticsearchSink.write(
        counts,
        countsIndex,
        countsKeys,
        config
      )

      SparkElasticsearchSink.write(
        trials,
        trialsIndex,
        trialsKeys,
        config
      )

      /* Display benchmark storage summary */

      println("\n=== Elasticsearch Benchmark Storage ===")
      println(s"Dataset ID: $datasetId")
      println(s"Run ID: $countsRun")
      println(s"Benchmark counts: $countsSize")
      println(s"Benchmark trials: $trialsSize")

      counts.agg(
        avg("relative_error").alias("mean_relative_error"),
        max("relative_error").alias("max_relative_error")
      ).show(false)

      trials.groupBy("algorithm")
        .agg(
          expr("percentile_approx(elapsed_ms, 0.5)")
            .alias("median_ms"),
          avg("process_cpu_ms")
            .alias("mean_cpu_ms"),
          avg("heap_used_after_bytes")
            .alias("mean_heap_bytes")
        )
        .show(false)

      counts.unpersist()
      trials.unpersist()

    } finally {
      spark.stop()
    }
  }

  /* Read completed Spark JSON exports */

  private def readExport(
                          spark: SparkSession,
                          path: String
                        ): DataFrame = {

    val directory = Paths.get(path)

    require(
      Files.isDirectory(directory),
      s"Missing export directory: $path"
    )

    require(
      Files.isRegularFile(directory.resolve("_SUCCESS")),
      s"Incomplete Spark export: $path"
    )

    val files = Files.list(directory)

    val parts = try {
      files.iterator().asScala
        .filter(p =>
          Files.isRegularFile(p) &&
            p.getFileName.toString.startsWith("part-") &&
            p.getFileName.toString.endsWith(".json")
        )
        .map(_.toString)
        .toVector
        .sorted
    } finally {
      files.close()
    }

    require(parts.nonEmpty, s"No JSON files in $path")

    spark.read
      .option("mode", "FAILFAST")
      .json(parts: _*)
  }

  /* Validate dataset identity and document uniqueness */

  private def validate(
                        df: DataFrame,
                        keys: Seq[String],
                        datasetId: String
                      ): Unit = {

    require(df.count() > 0, "Empty benchmark export")

    require(
      keys.forall(df.columns.contains),
      "Missing benchmark identity fields"
    )

    val invalidIdentity = keys
      .map(name => col(name).isNull)
      .reduce(_ || _)

    require(
      df.filter(invalidIdentity).limit(1).count() == 0,
      "Null benchmark identity"
    )

    require(
      df.filter(col("dataset_id") =!= lit(datasetId))
        .limit(1).count() == 0,
      "Benchmark dataset fingerprint mismatch"
    )

    require(
      df.groupBy(keys.map(col): _*)
        .count()
        .filter(col("count") > 1)
        .limit(1)
        .count() == 0,
      "Duplicate benchmark document identity"
    )
  }

  /* Verify that each export belongs to one benchmark run */

  private def getRunId(df: DataFrame): String = {

    val runs = df.select("run_id")
      .distinct()
      .collect()

    require(
      runs.length == 1,
      "Expected exactly one benchmark run"
    )

    runs.head.getString(0)
  }
}