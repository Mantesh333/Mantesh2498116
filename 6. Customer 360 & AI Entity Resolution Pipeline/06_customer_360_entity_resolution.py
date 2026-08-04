# Project 06: Multi-Region Customer 360 & AI Entity Resolution[cite: 12]

## Overview[cite: 12]
Graph-based identity resolution pipeline using PySpark GraphFrames to connect customer profiles across fragmented touchpoints into a unified master entity[cite: 12].

"""
Customer 360 Identity Resolution using PySpark & GraphFrames[cite: 11]
Author: Senior PySpark Architect[cite: 11]
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_identity_graph(spark: SparkSession, customer_links_df):
  """Generates connected component graph IDs to resolve duplicate identity clusters."""
  try:
    from graphframes import GraphFrame
  except ImportError:
    print(
        "GraphFrames package required. Execute with --packages"
        " graphframes:graphframes:0.8.2-spark3.2-s_2.12"
    )
    return

  email_nodes = customer_links_df.select(
      F.col("email").alias("id"), F.lit("EMAIL").alias("type")
  )
  phone_nodes = customer_links_df.select(
      F.col("phone").alias("id"), F.lit("PHONE").alias("type")
  )
  vertices = email_nodes.union(phone_nodes).distinct()

  edges = customer_links_df.select(
      F.col("email").alias("src"),
      F.col("phone").alias("dst"),
      F.lit("LINKED_TO").alias("relationship"),
  )

  g = GraphFrame(vertices, edges)

  spark.sparkContext.setCheckpointDir("/tmp/checkpoints")
  result = g.connectedComponents()

  resolved_identities = result.select(
      F.col("id").alias("identifier"),
      F.col("component").alias("master_customer_id"),
  )

  return resolved_identities


if __name__ == "__main__":
  print("Entity Resolution Graph Engine loaded.")