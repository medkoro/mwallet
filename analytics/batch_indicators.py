"""Batch analytics: read cold-path history from HDFS and compute indicators.

Source par défaut : le CSV complet de la voie froide (/data/raw/batch,
6,36 M lignes), cohérent avec l'entraînement ML et analytics/sql_insights.py.
--source stream calcule les mêmes indicateurs sur l'archive Parquet du flux.
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

STREAM_PATH = "/data/raw/stream"
BATCH_PATH = "/data/raw/batch/paysim.csv"
OUT_TYPE = "/data/processed/indicators_by_type"
OUT_SUMMARY = "/data/processed/summary"
SCHEMA = StructType([
    StructField("step", IntegerType()), StructField("type", StringType()),
    StructField("amount", DoubleType()), StructField("nameOrig", StringType()),
    StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()),
    StructField("nameDest", StringType()),
    StructField("oldbalanceDest", DoubleType()),
    StructField("newbalanceDest", DoubleType()),
    StructField("isFraud", IntegerType()),
    StructField("isFlaggedFraud", IntegerType()),
])

parser = argparse.ArgumentParser()
parser.add_argument("--source", choices=["batch", "stream"], default="batch")
args = parser.parse_args()

spark = (SparkSession.builder.appName("mWallet-Batch-Analytics")
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

if args.source == "stream":
    df = spark.read.parquet(STREAM_PATH)
else:
    df = spark.read.schema(SCHEMA).option("header", True).csv(BATCH_PATH)
# Les événements de test DLQ peuvent atteindre l'archive brute : on ne garde
# que les lignes exploitables.
df = df.filter(F.col("type").isNotNull() & F.col("amount").isNotNull())
print(f"Source: {args.source}, rows: {df.count()}")

by_type = (
    df.groupBy("type")
      .agg(
          F.count("*").alias("tx_count"),
          F.sum("amount").alias("total_amount"),
          F.sum(F.col("isFraud").cast("int")).alias("fraud_count"),
      )
      .withColumn("fraud_rate", F.col("fraud_count") / F.col("tx_count"))
      .orderBy(F.desc("tx_count"))
)

summary = df.agg(
    F.count("*").alias("total_tx"),
    F.sum(F.col("isFraud").cast("int")).alias("total_fraud"),
    F.sum("amount").alias("total_amount"),
).withColumn("fraud_rate", F.col("total_fraud") / F.col("total_tx"))

by_type.write.mode("overwrite").parquet(OUT_TYPE)
summary.coalesce(1).write.mode("overwrite").parquet(OUT_SUMMARY)

print("Indicators by type:")
by_type.show(truncate=False)
print("Summary:")
summary.show(truncate=False)

spark.stop()
