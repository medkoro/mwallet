"""Batch analytics: read cold-path history from HDFS and compute indicators."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("mWallet-Batch-Analytics").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

STREAM_PATH = "/data/raw/stream"
BATCH_PATH = "/data/raw/batch/paysim.csv"
OUT_TYPE = "/data/processed/indicators_by_type"
OUT_SUMMARY = "/data/processed/summary"

# Prefer the streamed Parquet history; fall back to the raw batch CSV.
try:
    df = spark.read.parquet(STREAM_PATH)
    source = "stream-parquet"
except Exception:
    raw = spark.read.option("header", True).option("inferSchema", True).csv(BATCH_PATH)
    df = raw.withColumn("isFraud", F.col("isFraud").cast("int")) \
            .withColumn("amount", F.col("amount").cast("double"))
    source = "batch-csv"

print(f"Source: {source}, rows: {df.count()}")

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

(by_type.write.mode("overwrite").parquet(OUT_TYPE))
(summary.coalesce(1).write.mode("overwrite").parquet(OUT_SUMMARY))

print("Indicators by type:")
by_type.show(truncate=False)
print("Summary:")
summary.show(truncate=False)

spark.stop()
