# Project 10: Containerized PySpark on Kubernetes (EKS/GKE)[cite: 4]

## Overview[cite: 4]
Production Kubernetes configuration and PySpark job deployment template using Spark-on-K8s Operator, Docker containerization, and dynamic pod scaling[cite: 4].

# FROM apache/spark-py:v3.5.0

# USER root
# WORKDIR /app

# COPY requirements.txt .
# RUN pip install --no-cache-dir -r requirements.txt

# COPY k8s_spark_app.py /app/

# USER 1001
# ENTRYPOINT ["/opt/tp/bin/spark-submit"]

"""
PySpark Application Configured for Kubernetes Dynamic Executor Allocation[cite: 3]
Author: Senior PySpark Architect[cite: 3]
"""

import os
from pyspark.sql import SparkSession


def init_k8s_spark_session():
  return (
      SparkSession.builder.appName("PySparkOnK8sApp")
      .config("spark.master", "k8s://https://kubernetes.default.svc")
      .config("spark.kubernetes.container.image", "myrepo/pyspark-k8s:latest")
      .config("spark.kubernetes.namespace", "spark-jobs")
      .config("spark.dynamicAllocation.enabled", "true")
      .config("spark.dynamicAllocation.minExecutors", "2")
      .config("spark.dynamicAllocation.maxExecutors", "50")
      .config(
          "spark.kubernetes.driver.pod.name",
          os.getenv("POD_NAME", "pyspark-driver"),
      )
      .getOrCreate()
  )


def main():
  spark = init_k8s_spark_session()
  print("Spark Session on K8s initialized with dynamic allocation.")

  df = spark.range(1, 100000000).selectExpr("id", "id * 2 as double_id")
  print(f"Total count: {df.count()}")


if __name__ == "__main__":
  main()