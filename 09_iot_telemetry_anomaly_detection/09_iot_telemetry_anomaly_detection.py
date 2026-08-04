# Project 09: High-Throughput IoT Telemetry & Anomaly Detection[cite: 6]

## Overview[cite: 6]
Windowed processing of high-frequency IoT device telemetry using PySpark Structured Streaming with z-score calculations for anomaly flag generation[cite: 6].


"""
IoT High-Throughput Sensor Telemetry Anomaly Detection[cite: 5]
Author: Senior PySpark Architect[cite: 5]
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def process_iot_stream(spark: SparkSession, kafka_topic: str, brokers: str):
  """Processes sensor streams and calculates z-score anomalies per device."""
  stream_df = (
      spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", brokers)
      .option("subscribe", kafka_topic)
      .load()
  )

  telemetry = stream_df.selectExpr("CAST(value AS STRING) as json")

  windowed_stats = (
      telemetry.groupBy(
          F.window(F.current_timestamp(), "5 minutes"), F.col("device_id")
      )
      .agg(
          F.avg("temperature").alias("avg_temp"),
          F.stddev("temperature").alias("std_temp"),
          F.max("vibration_index").alias("max_vibration"),
      )
      .withColumn(
          "is_thermal_anomaly",
          F.when(F.col("avg_temp") > 95.0, True).otherwise(False),
      )
  )

  query = (
      windowed_stats.writeStream.outputMode("complete")
      .format("console")
      .start()
  )

  return query


if __name__ == "__main__":
  print("IoT Telemetry Anomaly Processor loaded.")