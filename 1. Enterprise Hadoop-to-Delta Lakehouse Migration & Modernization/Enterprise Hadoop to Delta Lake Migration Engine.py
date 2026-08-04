"""
Enterprise Hadoop to Delta Lake Migration Engine[cite: 21]
Author: Senior PySpark Architect[cite: 21]
"""

import sys
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session(
    app_name: str = "HadoopToDeltaMigration",
) -> SparkSession:
  """Initialize SparkSession with Delta Lake configurations."""
  return (
      SparkSession.builder.appName(app_name)
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config(
          "spark.sql.catalog.spark_catalog",
          "org.apache.spark.sql.delta.catalog.DeltaCatalog",
      )
      .config("spark.sql.adaptive.enabled", "true")
      .getOrCreate()
  )


def migrate_hive_to_bronze(
    spark: SparkSession, hive_table: str, bronze_path: str
):
  """Ingest raw Hive source data into Bronze Delta Layer with metadata tracking."""
  print(f"Reading from legacy Hive table: {hive_table}")
  raw_df = spark.read.table(hive_table)

  bronze_df = raw_df.withColumn(
      "_ingestion_timestamp", F.current_timestamp()
  ).withColumn("_source_table", F.lit(hive_table))

  print(f"Writing to Bronze Delta Lake path: {bronze_path}")
  bronze_df.write.format("delta").mode("overwrite").option(
      "overwriteSchema", "true"
  ).save(bronze_path)


def process_bronze_to_silver(
    spark: SparkSession,
    bronze_path: str,
    silver_path: str,
    primary_keys: list,
):
  """Cleanse, deduplicate, and upsert (MERGE) into Silver Delta Layer."""
  print(f"Processing Bronze -> Silver for path: {silver_path}")
  bronze_df = spark.read.format("delta").load(bronze_path)

  # Deduplication based on primary key
  deduped_df = bronze_df.dropDuplicates(primary_keys)

  if not DeltaTable.isDeltaTable(spark, silver_path):
    deduped_df.write.format("delta").mode("overwrite").save(silver_path)
    print("Initialized Silver Delta Table.")
  else:
    silver_table = DeltaTable.forPath(spark, silver_path)
    merge_condition = " AND ".join(
        [f"target.{k} = source.{k}" for k in primary_keys]
    )

    silver_table.alias("target").merge(
        deduped_df.alias("source"), merge_condition
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print("Merged updates into Silver Delta Table successfully.")


if __name__ == "__main__":
  spark = create_spark_session()
  print("Migration pipeline script initialized.")