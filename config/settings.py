"""Configuration centralisée du projet mWallet."""
import os

# Kafka
KAFKA_BOOTSTRAP_HOST = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
KAFKA_BOOTSTRAP_INTERNAL = os.getenv("KAFKA_BOOTSTRAP_INTERNAL", "kafka:29092")

# Topics
TOPIC_RAW     = "raw-stream"
TOPIC_DLQ     = "dlq-stream"
TOPIC_RESULTS = "results-stream"

# HDFS
HDFS_RAW_STREAM  = "/data/raw/stream"
HDFS_RAW_BATCH   = "/data/raw/batch"
HDFS_PROCESSED   = "/data/processed"
HDFS_CHECKPOINTS = "/data/checkpoints"
HDFS_MODELS      = "/models"
