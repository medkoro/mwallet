![Architecture](docs/architecture.png)

# mWallet Big Data Pipeline 

## Architecture
- **Infrastructure:** Docker (`hadoopnet` network), Hadoop 3, Kafka KRaft 3.7.2.
- **Ingestion (Batch):** PaySim Dataset (493MB) loaded into HDFS `/data/raw/batch`.
- **Ingestion (Streaming):** Python Producer (PaySim) -> Kafka `raw-stream` -> Spark Structured Streaming -> HDFS `/data/raw/stream` (Parquet).
- **Robustness:** Checkpointing in HDFS, Dead Letter Queue (`dlq-stream`), Producer retries.

## Prerequisites
- Docker with containers `hadoop-master`, `hadoop-slave1`, `hadoop-slave2`, `kafka` already created on network `hadoopnet`.
- Python 3.12, virtualenv.
- PaySim CSV at `data/paysim.csv` (download from Kaggle; file is gitignored due to size).

## Setup
```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # optional overrides
```

## Start infrastructure
```bash
docker start hadoop-master hadoop-slave1 hadoop-slave2 kafka
docker exec -it hadoop-master start-all.sh
```

## Batch ingestion (cold path)
```bash
docker exec hadoop-master hdfs dfs -mkdir -p /data/raw/batch
docker exec hadoop-master hdfs dfs -put /path/to/paysim.csv /data/raw/batch/paysim.csv
# or from host:
# docker cp data/paysim.csv hadoop-master:/tmp/paysim.csv
# docker exec hadoop-master hdfs dfs -put /tmp/paysim.csv /data/raw/batch/paysim.csv
```

## Batch analytics (cold path)
Run after batch ingestion / streaming has populated HDFS:
```bash
docker cp analytics/batch_indicators.py hadoop-master:/tmp/batch_indicators.py
docker exec -it hadoop-master spark-submit /tmp/batch_indicators.py
```
Outputs: `/data/processed/indicators_by_type` and `/data/processed/summary` (Parquet).

## Streaming ingestion (hot path)
Copy the Spark job into the master container, then run it (Kafka connector is resolved from the Ivy cache):
```bash
docker cp ingestion/streaming/spark_ingest.py hadoop-master:/tmp/spark_ingest.py
docker exec -it hadoop-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  /tmp/spark_ingest.py
```
In another terminal, run the producer (from project root):
```bash
source venv/bin/activate
python ingestion/streaming/producer_paysim.py            # 500k messages at ~2000 tx/s
# python ingestion/streaming/producer_paysim.py --limit 0 --loop   # full dataset, continuous
```

## Verify
```bash
docker exec hadoop-master hdfs dfs -count /data/raw/stream
docker exec hadoop-master hdfs dfs -du -h /data/raw/stream
```

## Stop
- Stop Spark: `Ctrl+C` in its terminal, or `docker exec hadoop-master pkill -f spark_ingest.py`.
- Stop Hadoop/Kafka containers: `docker stop hadoop-master hadoop-slave1 hadoop-slave2 kafka`.

## Troubleshooting
- `Failed to find data source: kafka`: add `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0`.
- `OffsetOutOfRangeException` after Kafka retention: reset checkpoint `docker exec hadoop-master hdfs dfs -rm -r /data/checkpoints/raw-stream` (reprocesses available offsets).
- Producer connects to `localhost:9092` (host port); Spark uses internal `kafka:29092`.
- Spark runs on YARN by default in this image; ensure `start-all.sh` started ResourceManager/NodeManagers (`jps`).

## Dataset
- Name: PaySim (Mobile Money Fraud Detection)
- Source: Kaggle
