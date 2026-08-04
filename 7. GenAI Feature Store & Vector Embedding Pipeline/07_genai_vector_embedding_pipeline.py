# Project 07: GenAI Feature Store & Vector Embedding Pipeline[cite: 10]

## Overview[cite: 10]
Distributed PySpark job for parsing unstructured text logs, generating vector embeddings in parallel using transformer models, and upserting into a Vector Database[cite: 10].

"""
Distributed Text Vector Embedding Pipeline in PySpark for GenAI RAG Systems[cite: 9]
Author: Senior PySpark Architect[cite: 9]
"""

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, FloatType


def get_embedding_udf():
  """Pandas UDF for vectorized embedding batch inference using SentenceTransformers."""

  @F.pandas_udf(ArrayType(FloatType()))
  def generate_embeddings(text_series: pd.Series) -> pd.Series:
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer("all-MiniLM-L6-v2")
    embeddings = model.encode(text_series.tolist(), show_progress_bar=False)
    return pd.Series(embeddings.tolist())

  return generate_embeddings


def process_corpus_embeddings(
    spark: SparkSession, source_path: str, output_path: str
):
  raw_text_df = spark.read.format("delta").load(source_path)

  cleaned_df = raw_text_df.filter(F.col("doc_content").isNotNull()).withColumn(
      "cleaned_text", F.trim(F.col("doc_content"))
  )

  embed_udf = get_embedding_udf()
  vectorized_df = cleaned_df.withColumn(
      "text_vector", embed_udf(F.col("cleaned_text"))
  )

  vectorized_df.write.format("delta").mode("overwrite").save(output_path)
  print(
      "Successfully generated vector embeddings and stored at"
      f" {output_path}"
  )


if __name__ == "__main__":
  print("GenAI Vector Embedding Pipeline Module initialized.")