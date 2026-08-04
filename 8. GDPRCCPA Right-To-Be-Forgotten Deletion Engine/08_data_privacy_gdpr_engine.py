# Project 08: Automated Data Privacy & GDPR/CCPA Right-To-Be-Forgotten Engine[cite: 8]

## Overview[cite: 8]
Scalable targeted deletion engine executing Point Mutations (MERGE / DELETE) across Lakehouse datasets in compliance with GDPR/CCPA privacy SLAs without full table rewrites[cite: 8].


"""
Automated GDPR / CCPA Compliance & Data Anonymization Engine in Delta Lake[cite: 7]
Author: Senior PySpark Architect[cite: 7]
"""

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


class PrivacyComplianceEngine:

  def __init__(self, spark: SparkSession):
    self.spark = spark

  def execute_rtbf_deletion(
      self,
      table_path: str,
      user_ids_to_delete: list,
      id_column: str = "user_id",
  ):
    """Executes Right-To-Be-Forgotten (RTBF) deletion or pseudonymization."""
    if not DeltaTable.isDeltaTable(self.spark, table_path):
      raise ValueError(f"Target path {table_path} is not a valid Delta table.")

    delta_table = DeltaTable.forPath(self.spark, table_path)

    pseudonym_map = {
        "first_name": F.lit("ANONYMIZED"),
        "last_name": F.lit("ANONYMIZED"),
        "email": F.concat(F.lit("anon_"), F.sha2(F.col(id_column), 256)),
        "phone": F.lit("000-000-0000"),
        "_gdpr_purged": F.lit(True),
        "_purged_timestamp": F.current_timestamp(),
    }

    delete_ids_df = self.spark.createDataFrame(
        [(uid,) for uid in user_ids_to_delete], [id_column]
    )

    delta_table.alias("target").merge(
        delete_ids_df.alias("source"),
        f"target.{id_column} = source.{id_column}",
    ).whenMatchedUpdate(set=pseudonym_map).execute()

    print(
        f"Successfully anonymized {len(user_ids_to_delete)} users in Delta"
        f" Table: {table_path}"
    )


if __name__ == "__main__":
  spark = SparkSession.builder.appName("PrivacyEngine").getOrCreate()
  print("GDPR Deletion Engine module ready.")