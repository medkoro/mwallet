#!/usr/bin/env bash
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/docs/screenshots"
mkdir -p "$OUT"

capture() {
  local id="$1"
  local title="$2"
  local cmd="$3"
  local base="$4"
  printf '\n===== %s : %s =====\n' "$id" "$title"
  printf '$ %s\n' "$cmd"
  (cd "$ROOT" && bash -lc "$cmd") 2>&1 | tee "$OUT/${base}.txt"
}

printf 'Captures a enregistrer dans %s\n' "$OUT"
printf 'Pour chaque section, faire une capture du terminal et la renommer comme indique dans docs/RAPPORT.md\n'
printf 'Utiliser --jobs pour relancer les jobs lourds (producteur, streaming, analytics, ML).\n'

capture S01 "Depot et historique Git" "git status --short && git log --oneline -8" "S01_repo_git"
capture S02 "Provenance et volume du CSV" "head -3 data/paysim.csv; wc -l data/paysim.csv; du -h data/paysim.csv" "S02_donnees_csv"
capture S03 "Conteneurs actifs" "docker ps --format '{{.Names}}\t{{.Status}}' | grep -E 'hadoop|kafka'" "S03_docker_ps"
capture S04 "Processes Hadoop sur le master" "docker exec hadoop-master jps" "S04_jps_master"
capture S05 "Processes Hadoop sur les workers" "docker exec hadoop-slave1 jps; docker exec hadoop-slave2 jps" "S05_jps_slaves"
capture S06 "Sante HDFS" "docker exec hadoop-master hdfs dfsadmin -report | grep -E 'Live datanodes|DFS Remaining|Missing blocks'" "S06_hdfs_report"
capture S07 "Topics Kafka" "docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list" "S07_kafka_topics"
capture S08 "Donnees batch dans HDFS" "docker exec hadoop-master hdfs dfs -ls -h /data/raw/batch" "S08_batch_hdfs"
capture S09 "Fichiers Parquet du flux" "docker exec hadoop-master hdfs dfs -ls -h /data/raw/stream | head -20" "S09_stream_files"
capture S10 "Volume du flux" "docker exec hadoop-master hdfs dfs -count -h /data/raw/stream" "S10_stream_count"
capture S11 "Checkpoints de reprise" "docker exec hadoop-master hdfs dfs -ls -h /data/checkpoints/raw-stream" "S11_checkpoints"
capture S12 "Resultats batch dans HDFS" "docker exec hadoop-master hdfs dfs -ls -h /data/processed/indicators_by_type /data/processed/summary" "S12_batch_indicators"
capture S14 "Tableau des metriques ML" 'docker exec hadoop-master spark-sql -S -e "SELECT model, eval_set, round(auc,4) AS auc, round(precision,4) AS prec, round(recall,4) AS rec, round(f1,4) AS f1, tp, fp, fn, tn FROM parquet.\`/data/processed/ml_metrics\` ORDER BY eval_set, model"' "S14_ml_metrics_sql"
capture S15 "Modele versionne et pointeur LATEST" "docker exec hadoop-master hdfs dfs -ls -h /models/fraud; docker exec hadoop-master hdfs dfs -cat /models/fraud/LATEST; echo" "S15_model_artifacts"
capture S16 "Metadata du modele" "docker exec hadoop-master hdfs dfs -cat /models/fraud/20261203_081623/metadata.json" "S16_model_metadata"
capture S17 "Dossier du PipelineModel" "docker exec hadoop-master hdfs dfs -ls -h /models/fraud/20261203_081623/model" "S17_model_dir"
capture S19 "Detail du topic raw-stream" "docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic raw-stream" "S19_kafka_describe"

printf '\n===== S13 : sortie du job ML deja executee =====\n'
printf 'La sortie reussie du 3 decembre 2026 est dans le terminal de l utilisateur : source batch, rows=200000, tables de metriques, latest version 20261203_081623, reload check OK.\n'
printf 'Pour relancer le job, utiliser : bash scripts/capture_screenshots.sh --jobs\n'
printf '\n===== S18 : interface YARN / Spark UI =====\n'
printf 'Ouvrir http://localhost:8088 pendant le job S13 et faire une capture.\n'

if [[ "${1:-}" == "--jobs" ]]; then
  capture J01 "Copie des jobs dans le master" "docker cp analytics/batch_indicators.py hadoop-master:/tmp/batch_indicators.py; docker cp analytics/train_fraud_model.py hadoop-master:/tmp/train_fraud_model.py" "J01_docker_cp"
  capture J02 "Producteur PaySim vers Kafka" "cd /home/einar/mwallet && source venv/bin/activate && python ingestion/streaming/producer_paysim.py --limit 500000" "J02_producer"
  capture J03 "Ingestion Structured Streaming" "docker exec -it hadoop-master spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 /tmp/spark_ingest.py" "J03_streaming"
  capture J04 "Indicateurs batch" "docker exec -it hadoop-master spark-submit /tmp/batch_indicators.py" "J04_batch_analytics"
  capture J05 "Entrainement ML complet" "docker exec -it hadoop-master spark-submit /tmp/train_fraud_model.py" "J05_ml_training"
fi
