# Course Presentation Summary (mWallet Big Data Pipeline)

This file explains each part of the codebase that is **done** today, in presentation-friendly language. It follows the project PDF: batch/stream ingestion, HDFS storage, batch analytics, Spark ML model training, and documentation/runbooks.

## 1. Kafka Producer (`ingestion/streaming/producer_paysim.py`)
- Produces JSON messages from the **PaySim CSV** to Kafka topic **`raw-stream`**.
- Options: `--rate` (target tx/s, default 2000), `--limit` (default 500000, 0 = all) and `--loop` (replay forever).
- Uses asynchronous sends (`acks="all"`, 5 retries, gzip) and writes failed messages to the local file
  `data/failed/failed_paysim.log` so they can be replayed.
- Delivery semantics are **at-least-once**: no idempotent producer and no application-level deduplication.

## 2. Spark Structured Streaming Ingest (`ingestion/streaming/spark_ingest.py`)
- Reads from Kafka `raw-stream`, validates schema, drops nulls.
- Writes Parquet files to **HDFS `/data/raw/stream`** (batch and micro-batch aware).
- Uses **checkpoints** under `/data/checkpoints/raw-stream` for offset tracking and recovery
  (end-to-end semantics are at-least-once).
- Fixes used during dev:
  - `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0`
  - Deleted checkpoint after `OffsetOutOfRange` to recover.

## 3. HDFS Storage (Hadoop cluster on Docker)
Services: `hadoop-master` (NameNode + ResourceManager), `hadoop-slave1`/`hadoop-slave2` (DataNodes).
Key zones/paths:
- `/data/raw/stream`: Parquet from Spark streaming.
- `/data/raw/batch`: PaySim uploaded via `ingestion/batch/load_paysim_to_hdfs.sh`.
- `/data/processed/indicators_by_type`: batch indicators.
- `/data/processed/summary`: batch summary.
- `/models/fraud/<version>/model`: versioned Spark ML model (with `metadata.json` and `LATEST` pointer).
- `/models_dlq`, `/data/dlq`: planned later.

## 4. Batch Analytics (`analytics/batch_indicators.py`)
- Reads `/data/raw/stream` (cold-path Parquet history).
- Computes:
  - `indicators_by_type`: total rows, `fraud` count, `fraud_rate_by_type` per `type` (Cash_Out, Cash_in, Debit, Payment, Transfer, etc. when present).
  - `summary`: total rows, fraud count, global fraud rate.
- Writes results back to HDFS `/data/processed/...` for other teams to consume.

## 5. Machine Learning Model Training (`analytics/train_fraud_model.py`)
The ML job ran successfully on 3 December 2026 on the cold batch path (version `20261203_081623`).
- Trains a **Spark ML Pipeline** on fraud data:
  - `StringIndexer(type -> type_idx)`
  - `VectorAssembler(type_idx, amount, oldbalanceOrg, newbalanceOrig, oldbalanceDest, newbalanceDest, hour)`
  - `StandardScaler`
  - LogisticRegression / RandomForest / DecisionTree
- Split **train / validation / test (70/15/15)**; transformations are fitted on train only.
- Tunes LogisticRegression over `regParam=[0.0, 0.01, 0.1]` with **selection on validation**.
- Adds a **majority-class baseline**, **confusion matrix**, **precision**, **recall** and **F1 for the fraud class**
  (plus AUC and accuracy).
- Retrains the best model on train+validation, evaluates once on test, and saves a **versioned model**:
  `/models/fraud/<version>/model`, `metadata.json` and a `LATEST` pointer.
- Saves all metrics to `/data/processed/ml_metrics` and performs a reload check with `PipelineModel.load`.
- The job reads `/data/raw/batch/paysim.csv` (cold batch path) with an explicit schema;
  Kafka streaming is reserved for inference, per professor feedback. Default sampling is
  200,000 rows (`--sample-limit 200000`), sized to the 2-executor cluster.
- Selected model: RandomForest; test AUC 0.9831, precision 1.0, recall 0.5926, F1 0.7442
  (16 frauds found out of 27). Full results and screenshots: `docs/RAPPORT.md`.

## 6. Documentation / Reproducibility
- `README.md`: runbook (start Hadoop, verify HDFS, ingest, run analytics, run Spark ML).
- `.env.example`: environment variables for ports/paths.
- `docs/ARCHITECTURE.md`: full architecture from 0 to finish (new local file).
- `docs/roadmap.md`: remaining steps (inference, restitution, dashboard, final verification).

## 7. Git History (for progress timeline)
Commits already on GitHub:
- `26eb8a4` `feat(storage): add batch ingestion script and batch analytics indicators`
- `7df713e` etc. in earlier history for streaming/storage/docs.
- Most recent: `5b42589` `docs: structure into modules` (if present), `931f242` etc.

## 8. What Is NOT Done Yet (for honesty)
- **Hot-path inference / dead-letter**: no `streaming/inference.py` yet.
- **Restitution DB**: no `database/` or PostgreSQL container in repo.
- **Dashboard**: no `dashboard/` or Streamlit app yet.
- **Final verification/resume tests, report/video, infra-as-code**: not finished yet.

Use this file to explain: data flows, what each module does, why we chose Spark ML for 16GB, and the current position vs the 7-week PDF timeline.
