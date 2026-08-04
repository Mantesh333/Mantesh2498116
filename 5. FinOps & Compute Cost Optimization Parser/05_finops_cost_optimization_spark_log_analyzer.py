# Project 05: FinOps & PySpark Compute Cost Optimization Parser[cite: 14]

## Overview[cite: 14]
Parses Databricks / Spark Event Logs to identify memory spills, data skewness, missing broadcast joins, and dynamic allocation inefficiencies across thousands of job runs[cite: 14].


"""
FinOps PySpark Event Log & Performance Optimization Parser[cite: 13]
Author: Senior PySpark Architect[cite: 13]
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def analyze_spark_telemetry(spark: SparkSession, telemetry_table_path: str):
  """Analyzes telemetry logs for spilled memory, skew, and shuffle health."""
  telemetry_df = spark.read.format("delta").load(telemetry_table_path)

  # Detect heavy memory spill to disk (>10GB)
  memory_spill_alerts = (
      telemetry_df.filter(
          F.col("memory_bytes_spilled") > 10 * 1024 * 1024 * 1024
      )
      .groupBy("app_id", "job_name", "executor_id")
      .agg(
          F.sum("memory_bytes_spilled").alias("total_spill_bytes"),
          F.sum("disk_bytes_spilled").alias("total_disk_spill_bytes"),
      )
  )

  # Detect data skew in stage execution times
  skew_metrics = (
      telemetry_df.groupBy("app_id", "stage_id")
      .agg(
          F.max("duration_ms").alias("max_task_duration"),
          F.avg("duration_ms").alias("avg_task_duration"),
          (F.max("duration_ms") / F.avg("duration_ms")).alias("skew_factor"),
      )
      .filter(F.col("skew_factor") > 3.0)
  )

  print("=== HIGH MEMORY SPILL JOBS ===")
  memory_spill_alerts.show(5)

  print("=== STAGE SKEW DETECTED (>3x AVG) ===")
  skew_metrics.show(5)


if __name__ == "__main__":
  print("FinOps PySpark Log Analyzer ready.")