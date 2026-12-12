"""Hot-path fraud inference: Kafka -> versioned Spark ML model -> HDFS + Kafka.

The model version is read from the HDFS pointer /models/fraud/LATEST. The
PipelineModel contains the StringIndexer, VectorAssembler and StandardScaler
learned during training, so the streaming job only has to rebuild the `hour`
feature and call transform().

Valid events are written to:
  - HDFS Parquet: /data/processed/predictions
  - Kafka: results-stream (JSON, one message per prediction)

Malformed events are written to:
  - Kafka: dlq-stream
  - HDFS JSON: /data/dlq/inference
"""
import argparse
import sys

from pyspark import StorageLevel
from pyspark.ml import PipelineModel
from pyspark.sql import Column, SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType,
                               StructField, StructType)

EVENT_SCHEMA = StructType([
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
    StructField("isFlaggedFraud", IntegerType(), True),
])


def vector_to_array(col):
    """Appelle org.apache.spark.ml.functions.vector_to_array côté JVM.

    pyspark.ml.functions importe pandas, absent de l'image Hadoop ; l'appel
    JVM direct évite aussi un UDF Python (pas de worker Python à loger dans
    l'overhead de 256m de l'exécuteur).
    """
    sc = SparkSession.getActiveSession().sparkContext
    return Column(sc._jvm.org.apache.spark.ml.functions.vector_to_array(
        col._jc, "float64"))

REQUIRED_FEATURES = [
    "step", "type", "amount", "oldbalanceOrg", "newbalanceOrig",
    "oldbalanceDest", "newbalanceDest",
]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--topic", default="raw-stream")
    parser.add_argument("--results-topic", default="results-stream")
    parser.add_argument("--dlq-topic", default="dlq-stream")
    parser.add_argument("--model-root", default="/models/fraud")
    parser.add_argument("--prediction-path", default="/data/processed/predictions")
    parser.add_argument("--dlq-path", default="/data/dlq/inference")
    parser.add_argument("--checkpoint-path", default="/data/checkpoints/inference")
    parser.add_argument("--starting-offsets", default="latest",
                        choices=["latest", "earliest"])
    parser.add_argument("--trigger", default="10 seconds")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=5000)
    parser.add_argument("--once", action="store_true",
                        help="process currently available data then stop")
    return parser.parse_args()


def read_hdfs_text(spark, path):
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration())
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    if not fs.exists(hpath):
        raise FileNotFoundError(f"HDFS path not found: {path}")
    stream = fs.open(hpath)
    try:
        return stream.readLine().strip()
    finally:
        stream.close()


def validate(df):
    error = F.when(~F.col("parse_ok"), "malformed_json")
    error = error.when(
        F.col("transaction_id").isNull()
        | (F.trim(F.col("transaction_id")) == ""),
        "missing_transaction_id")
    for column in REQUIRED_FEATURES:
        error = error.when(F.col(column).isNull(), f"missing_{column}")
    error = error.when(F.col("amount") < 0, "negative_amount")
    return df.withColumn("validation_error", error)


def write_kafka(df, bootstrap, topic):
    if df.limit(1).count() == 0:
        return
    (df.write
     .format("kafka")
     .option("kafka.bootstrap.servers", bootstrap)
     .option("topic", topic)
     .save())


def main():
    args = parse_args()
    # Profil 10 Go : lancer avec --num-executors 1 pour laisser la place au
    # job d'ingestion (voir README). Micro-batchs plafonnés à 5 000 messages.
    spark = (SparkSession.builder.appName("mWallet-Inference")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    version = read_hdfs_text(spark, f"{args.model_root}/LATEST")
    model_path = f"{args.model_root}/{version}/model"
    model = PipelineModel.load(model_path)
    print(f"loaded model version={version} path={model_path}", flush=True)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap_servers)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw.select(
        F.col("value").cast("string").alias("raw_value"),
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"))
        # En mode PERMISSIVE, Spark 3.5 renvoie une struct de champs nuls (et
        # non null) pour un JSON invalide : on teste donc qu'au moins un champ
        # a été lu.
        .withColumn("parse_ok", F.col("event").isNotNull() & F.coalesce(
            *[F.col(f"event.{f.name}").cast("string")
              for f in EVENT_SCHEMA.fields]).isNotNull())
        .select("raw_value", "event.*", "parse_ok", "kafka_timestamp",
                "kafka_partition", "kafka_offset"))
    parsed = validate(parsed)

    def process_batch(batch_df, batch_id):
        batch_df.persist()
        try:
            valid = batch_df.filter(F.col("validation_error").isNull())
            invalid = batch_df.filter(F.col("validation_error").isNotNull())
            valid_count = valid.count()
            invalid_count = invalid.count()

            if valid_count:
                scored = model.transform(
                    valid.withColumn(
                        "hour", (F.col("step") % 24).cast(DoubleType())))
                predictions = scored.select(
                    F.col("transaction_id"),
                    F.col("step").cast(IntegerType()).alias("step"),
                    F.col("type"),
                    F.col("amount"),
                    F.col("nameOrig").alias("name_orig"),
                    F.col("nameDest").alias("name_dest"),
                    F.col("isFraud").cast(IntegerType()).alias("is_fraud_actual"),
                    F.col("prediction").cast(IntegerType()).alias("prediction"),
                    # vector_to_array reste dans la JVM : pas de worker Python,
                    # donc pas de mémoire overhead supplémentaire par exécuteur.
                    vector_to_array(F.col("probability"))[1]
                    .alias("fraud_probability"),
                    F.lit(version).alias("model_version"),
                    F.col("kafka_timestamp").alias("event_ts"),
                    F.current_timestamp().alias("processed_at"),
                    (F.unix_timestamp(F.current_timestamp())
                     - F.unix_timestamp(F.col("kafka_timestamp")))
                    .cast(DoubleType()).alias("latency_seconds"),
                )
                # Persisté pour ne pas rejouer model.transform pour Kafka.
                predictions = predictions.persist(StorageLevel.MEMORY_AND_DISK)
                predictions.write.mode("append").parquet(args.prediction_path)

                results = predictions.select(
                    F.col("transaction_id").cast("string")
                    .cast("binary").alias("key"),
                    F.to_json(F.struct(
                        "transaction_id", "step", "type", "amount",
                        "name_orig", "name_dest", "is_fraud_actual",
                        "prediction", "fraud_probability", "model_version",
                        "event_ts", "processed_at", "latency_seconds",
                    )).cast("binary").alias("value"))
                write_kafka(results, args.bootstrap_servers, args.results_topic)
                predictions.unpersist()

            if invalid_count:
                dlq = invalid.select(
                    F.coalesce(F.col("transaction_id"),
                               F.lit("unknown")).cast("string")
                    .cast("binary").alias("key"),
                    F.to_json(F.struct(
                        "raw_value", "validation_error", "kafka_timestamp",
                        "kafka_partition", "kafka_offset",
                    )).cast("binary").alias("value"))
                write_kafka(dlq, args.bootstrap_servers, args.dlq_topic)
                invalid.select(
                    "raw_value", "validation_error", "kafka_timestamp",
                    "kafka_partition", "kafka_offset",
                ).write.mode("append").json(args.dlq_path)

            print(f"batch={batch_id} valid={valid_count} "
                  f"invalid={invalid_count}", flush=True)
        finally:
            batch_df.unpersist()

    writer = (parsed.writeStream
              .foreachBatch(process_batch)
              .option("checkpointLocation", args.checkpoint_path))
    if args.once:
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=args.trigger).start()
    query.awaitTermination()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001 - surface the error in YARN logs
        print(f"inference failed: {exc}", file=sys.stderr, flush=True)
        raise
