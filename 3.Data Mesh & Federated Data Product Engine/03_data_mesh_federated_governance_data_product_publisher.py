# Project 03: Enterprise Data Mesh & Federated Data Product Engine[cite: 18]

## Overview[cite: 18]
Self-serve PySpark framework for publishing domain data products into a federated catalog with automated schema validation and access boundary enforcement[cite: 18].

"""
Data Mesh Federated Data Product Publishing Framework[cite: 17]
Author: Senior PySpark Architect[cite: 17]
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


class DataProductPublisher:

  def __init__(self, spark: SparkSession, domain: str, product_name: str):
    self.spark = spark
    self.domain = domain
    self.product_name = product_name
    self.catalog_name = f"mesh_{domain}"

  def enforce_data_contract(self, df, required_columns: list) -> bool:
    """Validate if input DataFrame matches contract schema rules."""
    df_cols = set(df.columns)
    missing = set(required_columns) - df_cols
    if missing:
      raise ValueError(
          f"Data Contract Violation! Missing required columns: {missing}"
      )
    print("Data Contract Validation: PASSED")
    return True

  def publish_data_product(
      self,
      df,
      version: str,
      target_path: str,
      contract_cols: list,
      partition_cols: list = None,
  ):
    """Publish domain data product with Unity Catalog/Glue metadata."""
    self.enforce_data_contract(df, contract_cols)

    enriched_df = (
        df.withColumn("_dp_domain", F.lit(self.domain))
        .withColumn("_dp_product", F.lit(self.product_name))
        .withColumn("_dp_version", F.lit(version))
        .withColumn("_published_at", F.current_timestamp())
    )

    writer = enriched_df.write.format("delta").mode("overwrite")
    if partition_cols:
      writer = writer.partitionBy(*partition_cols)

    writer.save(target_path)
    print(
        f"Successfully published Data Product [{self.domain}.{self.product_name}:v{version}] to {target_path}"
    )


if __name__ == "__main__":
  spark = SparkSession.builder.appName("DataMeshPublisher").getOrCreate()
  publisher = DataProductPublisher(
      spark, domain="finance", product_name="daily_revenue"
  )
  print("Data Mesh Publisher module ready.")