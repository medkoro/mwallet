"""Spark Structured Streaming : Kafka(raw-stream) -> HDFS(Parquet) + DLQ."""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

schema = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("step", IntegerType(), True),
    StructField("type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("nameOrig", StringType(), True),
    StructField("oldbalanceOrg", DoubleType(), True),
    StructField("newbalanceOrig", DoubleType(), True),
    StructField("nameDest", StringType(), True),
    StructField("oldbalanceDest", DoubleType(), True),
    StructField("newbalanceDest", DoubleType(), True),
    StructField("isFraud", IntegerType(), True),
    StructField("isFlaggedFraud", IntegerType(), True)
])

spark = (SparkSession.builder
         .appName("mWallet-PaySim-Ingestion")
         .config("spark.sql.shuffle.partitions", "6")
         .config("spark.streaming.stopGracefullyOnShutdown", "true")
         .getOrCreate())

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "raw-stream")
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw.select(from_json(col("value").cast("string"), schema).alias("d"))
             .select("d.*")
             .withColumn("ingestion_time", current_timestamp()))

def write_batch(batch_df, batch_id):
    valid = batch_df.filter(col("transaction_id").isNotNull() & col("amount").isNotNull())
    invalid = batch_df.filter(col("transaction_id").isNull() | col("amount").isNull())

    (valid.write.mode("append").parquet("/data/raw/stream"))
    if invalid.count() > 0:
        (invalid.selectExpr("to_json(struct(*)) AS value")
                .write.format("kafka")
                .option("kafka.bootstrap.servers", "kafka:29092")
                .option("topic", "dlq-stream")
                .save())

query = (parsed.writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", "/data/checkpoints/raw-stream")
         .trigger(processingTime="30 seconds")
         .start())

query.awaitTermination()
