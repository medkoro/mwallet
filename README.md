# mWallet — Big Data Pipeline for Mobile-Money Fraud Detection

End-to-end Big Data pipeline on the **PaySim** mobile-money dataset (6.36 M transactions):
batch ingestion and analytics on **HDFS + Spark**, a **Spark ML** fraud classifier trained on the
cold path, **real-time scoring** of a Kafka stream with Spark Structured Streaming, and restitution
in **PostgreSQL + Streamlit**. Everything runs in Docker on a single 10 GB RAM host.

![mWallet architecture](docs/architecture.png)

> Regenerate the diagram with `python scripts/generate_architecture.py` (requires Pillow).

## Tech stack
| Layer | Technology |
|---|---|
| Storage | Hadoop HDFS 3.3.6 (1 NameNode, 2 DataNodes, replication 2) |
| Processing | Apache Spark 3.5.0 on YARN — Spark SQL, Spark ML, Structured Streaming |
| Messaging | Apache Kafka 3.7.2 (KRaft) — `raw-stream`, `results-stream`, `dlq-stream` |
| Serving | PostgreSQL 15, Streamlit dashboard |
| Runtime | Docker Compose, Python 3.12 |

## Project structure
```
.
├── config/                  # shared settings (env-driven)
├── ingestion/
│   ├── batch/               # load_paysim_to_hdfs.sh  -> /data/raw/batch
│   └── streaming/           # producer_paysim.py (CSV -> Kafka), spark_ingest.py (Kafka -> HDFS Parquet)
├── analytics/               # batch_indicators.py, sql_insights.py, train_fraud_model.py
├── streaming/               # inference.py (real-time scoring with /models/fraud/LATEST)
├── restitution/             # consumer_to_postgres.py, load_indicators.py
├── dashboard/               # Streamlit app (app.py)
├── infra/                   # docker-compose.yml, Hadoop/Spark image + 10 GB conf, Python image, Postgres schema
├── scripts/                 # apply_10gb_profile.sh, test_dlq.py, generate_architecture.py
└── docs/                    # architecture.png, ARCHITECTURE.md
```

## Architecture
- **Infrastructure:** Docker (`hadoopnet` network), Hadoop 3.3.6 + Spark 3.5.0 on YARN (1 master, 2 workers), Kafka KRaft 3.7.2, PostgreSQL 15, Streamlit.
- **Cold path (batch):** PaySim CSV (493 MB, 6.36 M rows) in HDFS `/data/raw/batch` → Spark indicators + Spark SQL insights → Spark ML training (versioned model in `/models/fraud`).
- **Hot path (streaming):** Python producer → Kafka `raw-stream` → Spark Structured Streaming:
  - `spark_ingest.py` archives raw events in HDFS `/data/raw/stream` (Parquet);
  - `streaming/inference.py` scores events with `/models/fraud/LATEST` → HDFS `/data/processed/predictions` + Kafka `results-stream`.
- **Restitution:** `results-stream` → `restitution/consumer_to_postgres.py` → PostgreSQL → Streamlit dashboard (`dashboard/app.py`, auto-refresh). Batch indicators are loaded with `restitution/load_indicators.py`.
- **Robustness:** HDFS checkpoints, Dead Letter Queue (`dlq-stream` + `/data/dlq/inference`), producer retries, idempotent upsert in PostgreSQL.

## 10 GB RAM profile
The whole stack is sized for a host with **10 GB of RAM** (WSL2/Docker included):

| Component | Memory |
|---|---|
| `hadoop-master` (NameNode 384m, SecondaryNN 192m, ResourceManager 384m, 2 Spark drivers 512m in client mode) | cap 2.75 GB |
| `hadoop-slave1/2` (DataNode 256m, NodeManager 256m, **YARN 2048 MB each**) | cap 2.5 GB each |
| `kafka` (heap 384m) | cap 768 MB |
| `postgres` (shared_buffers 64MB) / restitution / dashboard | 384 / 192 / 384 MB |
| Spark ApplicationMaster | 384m + 384m overhead = 768 MB |
| Spark executor | 768m + 256m overhead = 1024 MB, 1 core |

Files: `infra/hadoop/conf/` (yarn-site, capacity-scheduler, spark-defaults, daemon heaps). They are baked into the
compose image; for manually created containers run `bash scripts/apply_10gb_profile.sh` once.

Scheduling rules on the 4 GB YARN cluster:
- **Streaming mode:** ingestion + inference together, each with `--num-executors 1` (2 × 1.8 GB).
- **Batch mode:** stop streaming jobs, then run indicators / SQL / ML with 2 executors.
- Close other Docker stacks first; on WSL set `memory=10GB` in `%UserProfile%\.wslconfig`.

## Prerequisites
- Docker (Compose v2), Python 3.12, virtualenv.
- PaySim CSV at `data/paysim.csv` (download from Kaggle; file is gitignored due to size).

## Setup
```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # optional overrides
```

## Start infrastructure
Reproducible stack (builds the 10 GB image, formats HDFS on first start, creates topics and schema):
```bash
docker compose -f infra/docker-compose.yml --env-file .env up -d --build
```
Or, with the containers created manually during the course:
```bash
docker start hadoop-master hadoop-slave1 hadoop-slave2 kafka mwallet-postgres
bash scripts/apply_10gb_profile.sh      # once; restarts HDFS + YARN with the 10 GB profile
```

## Batch ingestion (cold path)
```bash
# compose stack (project mounted read-only at /workspace in hadoop-master):
docker compose -f infra/docker-compose.yml exec hadoop-master \
  bash /workspace/ingestion/batch/load_paysim_to_hdfs.sh /workspace/data/paysim.csv
# manual containers:
docker cp data/paysim.csv hadoop-master:/tmp/paysim.csv
docker exec hadoop-master hdfs dfs -put -f /tmp/paysim.csv /data/raw/batch/paysim.csv
```

## Batch analytics (cold path)
```bash
docker cp analytics/batch_indicators.py hadoop-master:/tmp/batch_indicators.py
docker cp analytics/sql_insights.py hadoop-master:/tmp/sql_insights.py
docker exec hadoop-master spark-submit /tmp/batch_indicators.py
docker exec hadoop-master spark-submit /tmp/sql_insights.py
python restitution/load_indicators.py      # HDFS Parquet -> PostgreSQL (WebHDFS)
```
Outputs: `/data/processed/indicators_by_type`, `/data/processed/summary`, `/data/processed/sql/*`.

## ML training (cold path)
Training reads the **batch** file `/data/raw/batch/paysim.csv`; the Kafka stream is reserved for inference.
Stop streaming jobs first (batch mode). Default sample: 200,000 rows.
```bash
docker cp analytics/train_fraud_model.py hadoop-master:/tmp/train_fraud_model.py
docker exec -it hadoop-master spark-submit --driver-memory 768m /tmp/train_fraud_model.py
# smaller sample (optional): --sample-limit 50000
```
Outputs:
- `/models/fraud/<version>/model` (versioned PipelineModel), `metadata.json`, and `/models/fraud/LATEST`
- `/data/processed/ml_metrics` (baseline, validation and test metrics with confusion matrix, precision, recall, F1)
- The job reloads the saved model and scores 10 test rows as a smoke test (`reload check: OK`).

## Streaming: ingestion + real-time inference (hot path)
Two Spark jobs, one executor each (streaming mode):
```bash
PKG=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
docker cp ingestion/streaming/spark_ingest.py hadoop-master:/tmp/spark_ingest.py
docker cp streaming/inference.py hadoop-master:/tmp/inference.py
docker exec -d hadoop-master spark-submit --packages $PKG --num-executors 1 /tmp/spark_ingest.py
docker exec -it hadoop-master spark-submit --packages $PKG --num-executors 1 /tmp/inference.py
# replay what is already in Kafka then stop:  /tmp/inference.py --starting-offsets earliest --once
```
Producer (host, project root):
```bash
source venv/bin/activate
python ingestion/streaming/producer_paysim.py --limit 50000 --rate 1000
python scripts/test_dlq.py                 # malformed events -> dlq-stream + /data/dlq/inference
```

## Restitution: PostgreSQL + dashboard
With compose, `restitution` and `dashboard` services start automatically. Manually:
```bash
python restitution/consumer_to_postgres.py           # results-stream -> table predictions (upsert)
streamlit run dashboard/app.py                       # http://localhost:8501
```

## Verify
```bash
docker exec hadoop-master hdfs dfs -count /data/raw/stream /data/processed/predictions
docker exec hadoop-master hdfs dfs -ls -h /models/fraud /data/processed/ml_metrics
docker exec mwallet-postgres psql -U mwallet -c "SELECT prediction, count(*) FROM predictions GROUP BY 1"
docker stats --no-stream
```

## Stop
- Stop Spark: `Ctrl+C` in its terminal, or `docker exec hadoop-master pkill -f spark_ingest.py` / `pkill -f inference.py`.
- Compose stack: `docker compose -f infra/docker-compose.yml down` (add `-v` to wipe HDFS/Kafka/PostgreSQL volumes).
- Stop Hadoop/Kafka containers: `docker stop hadoop-master hadoop-slave1 hadoop-slave2 kafka`.

## Troubleshooting
- `Failed to find data source: kafka`: add `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0`.
- `OffsetOutOfRangeException` after Kafka retention: reset checkpoint `docker exec hadoop-master hdfs dfs -rm -r /data/checkpoints/raw-stream` (reprocesses available offsets).
- Producer connects to `localhost:9092` (host port); Spark uses internal `kafka:29092`.
- Spark runs on YARN by default in this image; ensure ResourceManager/NodeManagers are up (`jps`).
- Application stuck in `ACCEPTED`: the 4 GB YARN cluster is full; stop the streaming jobs (`yarn application -list`, `yarn application -kill <id>`).
- Executor killed / `OutOfMemoryError`: lower `--sample-limit` or `--max-offsets-per-trigger`, do not raise executor memory above 768m.

## Dataset
- Name: PaySim (Mobile Money Fraud Detection)
- Source: Kaggle
