import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import java.lang.management.ManagementFactory
import java.util.UUID

object DistinctBenchmark {
  case class Measurement(algorithm: String, trial: Int, elapsed_ms: Double,
    process_cpu_ms: Double, heap_used_after_bytes: Long, gc_time_ms: Long,
    input_rows: Long, input_partitions: Int, dataset_id: String, run_id: String, rsd: Double,
    spark_version: String, java_version: String, spark_master: String, shuffle_partitions: Int)

  def main(args: Array[String]): Unit = {
    require(args.length <= 4, "Usage: DistinctBenchmark [events.jsonl] [output-directory] [repeats>=2] [rsd]")
    val input = args.headOption.getOrElse("dataset/campaign_events_demo.jsonl")
    val output = args.lift(1).getOrElse("analytics-output")
    val repeats = args.lift(2).map(_.toInt).getOrElse(3)
    val rsd = args.lift(3).map(_.toDouble).getOrElse(.05)
    require(repeats >= 2 && rsd >= .01 && rsd <= .3, "repeats >= 2 and 0.01 <= rsd <= 0.3 required")
    val spark = CampaignAnalytics.session("CampaignIQ - Exact vs HyperLogLog++")
    import spark.implicits._
    try {
      val events = CampaignAnalytics.readEvents(spark, input)
      val users = events.filter(col("event_type") === "impression").select("campaign", "uid")
        .persist(StorageLevel.MEMORY_AND_DISK)
      val n = users.count(); val partitions = users.rdd.getNumPartitions
      val datasetId = CampaignAnalytics.fingerprint(input); val runId = UUID.randomUUID().toString
      def query(algorithm: String): DataFrame = users.groupBy("campaign").agg(
        (if (algorithm == "exact") countDistinct("uid") else approx_count_distinct(col("uid"), rsd)).as("users"))
      // Warm both paths; alternate first-run order to reduce cache/JIT ordering bias.
      query("exact").collect(); query("hll").collect()
      val measurements = scala.collection.mutable.ArrayBuffer.empty[Measurement]
      var exact = Array.empty[Row]; var approximate = Array.empty[Row]
      val os = ManagementFactory.getOperatingSystemMXBean.asInstanceOf[com.sun.management.OperatingSystemMXBean]
      def gcMillis: Long = { import scala.jdk.CollectionConverters._
        ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getCollectionTime.max(0L)).sum }
      for (trial <- 1 to repeats; algorithm <- (if (trial % 2 == 1) Seq("exact", "hll") else Seq("hll", "exact"))) {
        val df = query(algorithm)
        val gcBefore = gcMillis; val cpuBefore = os.getProcessCpuTime; val start = System.nanoTime()
        val rows = df.collect()
        val elapsed = (System.nanoTime() - start) / 1e6
        val cpu = (os.getProcessCpuTime - cpuBefore) / 1e6
        val heap = ManagementFactory.getMemoryMXBean.getHeapMemoryUsage.getUsed
        measurements += Measurement(algorithm, trial, elapsed, cpu, heap, gcMillis - gcBefore,
          n, partitions, datasetId, runId, rsd, spark.version, System.getProperty("java.version"),
          spark.sparkContext.master, spark.conf.get("spark.sql.shuffle.partitions").toInt)
        if (algorithm == "exact") exact = rows else approximate = rows
      }
      val e = exact.map(r => (r.getString(0), r.getLong(1))).toSeq.toDF("campaign", "exact_users")
      val a = approximate.map(r => (r.getString(0), r.getLong(1))).toSeq.toDF("campaign", "approx_users")
      val comparison = e.join(a, Seq("campaign"), "full")
        .withColumn("relative_error", abs(col("approx_users") - col("exact_users")) / col("exact_users"))
        .withColumn("dataset_id", lit(datasetId)).withColumn("run_id", lit(runId)).withColumn("rsd", lit(rsd))
      CampaignAnalytics.writeJson(comparison.orderBy("campaign"), s"$output/benchmark_counts")
      CampaignAnalytics.writeJson(measurements.toSeq.toDF(), s"$output/benchmark_trials")
      comparison.agg(avg("relative_error").as("mean_relative_error"), max("relative_error").as("max_relative_error")).show(false)
      measurements.toSeq.toDF().groupBy("algorithm").agg(expr("percentile_approx(elapsed_ms, 0.5)").as("median_ms")).show(false)
      users.unpersist(); events.unpersist()
    } finally spark.stop()
  }
}
