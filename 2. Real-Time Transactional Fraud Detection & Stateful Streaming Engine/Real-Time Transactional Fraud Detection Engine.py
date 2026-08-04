# Project 02: Real-Time Transactional Fraud Detection Engine[cite: 20]

## Overview[cite: 20]
Low-latency stateful streaming engine consuming Kafka credit card transactions, applying time-window aggregations, and calculating stateful risk scores in PySpark Structured Streaming[cite: 20].

"""
Real-Time Fraud Detection using PySpark Structured Streaming & Stateful Operations[cite: 19]
Author: Senior PySpark Architect[cite: 19]
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructType,
    TimestampType,
)


def init_streaming_session():
  return (
      SparkSession.builder.appName("RealTimeFraudDetection")
      .config("spark.sql.shuffle.partitions", "10")
      .getOrCreate()
  )


def process_fraud_stream(
    kafka_bootstrap_servers: str, kafka_topic: str, checkpoint_dir: str
):
  spark = init_streaming_session()

  schema = (
      StructType()
      .add("transaction_id", StringType())
      .add("account_id", StringType())
      .add("amount", DoubleType())
      .add("location", StringType())
      .add("timestamp", TimestampType())
  )

  raw_kafka_df = (
      spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", kafka_bootstrap_servers)
      .option("subscribe", kafka_topic)
      .option("startingOffsets", "latest")
      .load()
  )

  parsed_df = (
      raw_kafka_df.selectExpr("CAST(value AS STRING) as json_payload")
      .select(F.from_json("json_payload", schema).alias("data"))
      .select("data.*")
  )

  # Watermarking and 10-minute sliding window per account
  windowed_aggregates = (
      parsed_df.withWatermark("timestamp", "10 minutes")
      .groupBy(
          F.window(F.col("timestamp"), "10 minutes", "2 minutes"),
          F.col("account_id"),
      )
      .agg(
          F.count("transaction_id").alias("tx_count_10m"),
          F.sum("amount").alias("tx_sum_10m"),
          F.max("amount").alias("max_single_tx"),
      )
  )

  # Flag velocity anomalies
  fraud_alerts = windowed_aggregates.filter(
      (F.col("tx_count_10m") > 15) | (F.col("max_single_tx") > 10000.0)
  ).select(
      F.col("account_id"),
      F.col("window.start").alias("window_start"),
      F.col("window.end").alias("window_end"),
      F.col("tx_count_10m"),
      F.col("max_single_tx"),
      F.lit("HIGH_VELOCITY_OR_AMOUNT").alias("alert_type"),
  )

  query = (
      fraud_alerts.writeStream.outputMode("update")
      .format("console")
      .option("checkpointLocation", checkpoint_dir)
      .start()
  )

  return query


if __name__ == "__main__":
  print("Fraud Detection Streaming Module Loaded.")