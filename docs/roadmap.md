# Roadmap to finish mWallet (per project PDF)

Chosen ML task: fraud classification (PaySim). Pipeline: StringIndexer + VectorAssembler +
StandardScaler + classifier. Three techniques are compared (LogisticRegression, RandomForest,
DecisionTree); LogisticRegression is tuned on `regParam`, and the best validation model is
retrained on train+validation. Evaluation covers a majority-class baseline, confusion matrix,
precision/recall/F1 for the fraud class and AUC. The model is versioned under
`/models/fraud/<version>` with metadata and a `LATEST` pointer.

## Done
1. ML training (Week 3) — done 2026-12-03 on cold batch data
   - Code: `analytics/train_fraud_model.py` includes train/validation/test split,
     baseline, confusion matrix, precision/recall/F1 (fraud class), LR tuning on validation,
     versioned model, metadata and reload check.
   - Run: `spark-submit /tmp/train_fraud_model.py` (default 200,000-row batch sample).
   - Outputs: `/models/fraud/20261203_081623/model`, `metadata.json`,
     `/models/fraud/LATEST`, metrics in `/data/processed/ml_metrics`.
   - Result: selected RandomForest (validation AUC 0.9994); test AUC 0.9831, precision 1.0,
     recall 0.5926, F1 0.7442; `reload check: OK`.

## Remaining steps
2. Hot path inference (Week 4)
   - Add `streaming/inference.py`: load the version from `/models/fraud/LATEST`, predict on
     Kafka raw-stream, write predictions to HDFS /data/processed/predictions and Kafka
     results-stream.
3. Restitution (Week 4)
   - Add PostgreSQL (or MongoDB) container + schema; write predictions/indicators from Spark.
   - Add Streamlit dashboard reading predictions/indicators with auto-refresh.
4. Analytics (Week 4)
   - Add Spark SQL queries (fraud by type, hourly, top origins) feeding dashboard.
5. Robustness verification (Week 5)
   - Restart containers/Spark, verify checkpoint resume without data loss/duplication.
   - Test DLQ path with malformed JSON.
6. Deliverables (Week 5-7)
   - Add docker-compose.yml + Dockerfiles + .env.example (done) for reproducible infra.
   - Finalize README (done), report <=20 pages with contributions, 10-min video.

## Resource notes (16GB ROG)
- Keep Spark executors at 2g x2, driver 2g; sample training data to <=200k rows.
- Stop streaming jobs before heavy batch/ML jobs to free YARN AM slot.
