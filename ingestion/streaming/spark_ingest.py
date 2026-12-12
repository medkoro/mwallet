from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import *

spark = (SparkSession.builder.appName("mWallet-Ingest")
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("transaction_id", StringType()), StructField("step", IntegerType()),
    StructField("type", StringType()), StructField("amount", DoubleType()),
    StructField("nameOrig", StringType()), StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()), StructField("nameDest", StringType()),
    StructField("oldbalanceDest", DoubleType()), StructField("newbalanceDest", DoubleType()),
    StructField("isFraud", IntegerType()), StructField("isFlaggedFraud", IntegerType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "raw-stream")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", 20000)   # profil 10 Go
       .option("failOnDataLoss", "false")
       .load())

parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"),
                     F.col("timestamp").alias("kafka_ts"))
          .select("d.*", "kafka_ts")
          .filter(F.col("transaction_id").isNotNull())      # drops malformed JSON
          .withColumn("ingest_ts", F.current_timestamp()))

(parsed.writeStream.format("parquet")
 .option("path", "/data/raw/stream")
 .option("checkpointLocation", "/data/checkpoints/raw-stream")
 .trigger(processingTime="30 seconds")
 .start().awaitTermination())