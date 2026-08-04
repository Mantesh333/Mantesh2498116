# Project 04: Automated PySpark Data Quality & Observability Framework[cite: 16]

## Overview[cite: 16]
Production-grade DQ rule executor and telemetry publisher using PySpark. Validates completeness, uniqueness, integrity, and threshold bounds across datasets[cite: 16].

"""
PySpark Data Quality & Observability Verification Engine[cite: 15]
Author: Senior PySpark Architect[cite: 15]
"""

from dataclasses import dataclass
from typing import List
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


@dataclass
class DQRule:
  rule_type: str  # 'NOT_NULL', 'UNIQUE', 'VALUE_RANGE'
  column: str
  min_val: float = None
  max_val: float = None


class DataQualityEngine:

  def __init__(self, spark: SparkSession):
    self.spark = spark

  def run_checks(self, df, rules: List[DQRule]):
    total_count = df.count()
    results = []

    for rule in rules:
      if rule.rule_type == "NOT_NULL":
        null_count = df.filter(F.col(rule.column).isNull()).count()
        status = "PASS" if null_count == 0 else "FAIL"
        results.append({
            "column": rule.column,
            "metric": "null_count",
            "val": null_count,
            "status": status,
        })

      elif rule.rule_type == "UNIQUE":
        dup_count = total_count - df.select(rule.column).distinct().count()
        status = "PASS" if dup_count == 0 else "FAIL"
        results.append({
            "column": rule.column,
            "metric": "duplicate_count",
            "val": dup_count,
            "status": status,
        })

      elif rule.rule_type == "VALUE_RANGE":
        invalid_count = df.filter(
            (F.col(rule.column) < rule.min_val)
            | (F.col(rule.column) > rule.max_val)
        ).count()
        status = "PASS" if invalid_count == 0 else "FAIL"
        results.append({
            "column": rule.column,
            "metric": "out_of_range",
            "val": invalid_count,
            "status": status,
        })

    results_df = self.spark.createDataFrame(results)
    return results_df


if __name__ == "__main__":
  spark = SparkSession.builder.appName("DQEngine").getOrCreate()
  print("Data Quality Engine initialized.")