# mWallet Big Data Pipeline - TP3

## Architecture
- **Infrastructure:** Docker (`hadoopnet` network), Hadoop 3, Kafka KRaft 3.7.2.
- **Ingestion (Batch):** PaySim Dataset (493MB) loaded into HDFS `/data/raw/batch`.
- **Ingestion (Streaming):** Python Producer (PaySim) -> Kafka `raw-stream` -> Spark Structured Streaming -> HDFS `/data/raw/stream` (Parquet).
- **Robustness:** Checkpointing in HDFS, Dead Letter Queue (`dlq-stream`), Producer retries.

## How to run
1. Start containers: `docker start hadoop-master hadoop-slave1 hadoop-slave2 kafka`
2. Start Hadoop: `docker exec -it hadoop-master start-all.sh`
3. Start Producer: `python ingestion/streaming/producer_paysim.py`
4. Start Spark: `docker exec -it hadoop-master spark-submit ... /tmp/spark_ingest.py`

## Dataset
- Name: PaySim (Mobile Money Fraud Detection)
- Source: Kaggle
