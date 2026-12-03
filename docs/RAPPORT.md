# Rapport de projet — mWallet Big Data Pipeline

**Module :** Big Data Plateformes et Big Data Analytics  
**Sujet :** Pipeline Big Data de bout en bout — détection de fraude PaySim  
**Date :** 2 décembre 2026  
**Équipe :** 4 étudiants (contributions à compléter en section 5)

> Ce rapport couvre tout ce qui a été réalisé, depuis la préparation des données jusqu'à la dernière exécution de l'entraînement ML (version `20261203_081623`). Celle-ci utilise la **voie froide batch** conformément au retour du professeur : la voie chaude Kafka sert à l'inférence, pas à l'apprentissage. Les captures d'écran sont prévues à chaque étape : les commandes exactes sont dans l'annexe A et dans `scripts/capture_screenshots.sh`.

![S01 — Dépôt et historique Git](screenshots/S01_repo_git.png)

## 1. Cas métier et données

### 1.1 Problème et objectif
Le cas métier est la détection de transactions frauduleuses dans des données de mobile money. La tâche ML retenue est une **classification binaire** : prédire `isFraud` (0 = normal, 1 = fraude) à partir des variables disponibles au moment de la transaction.

### 1.2 Provenance et volume
- Source : dataset **PaySim** (Kaggle), fichier local `data/paysim.csv` (≈ 493 Mo).
- Jeu complet (voie froide) : **/data/raw/batch/paysim.csv**, **6 362 620 transactions**, **8 213 fraudes**, soit **0,129 %** de fraudes.
- La fiche de projet demande de documenter le volume, **sans minimum de lignes pour l'entraînement** ; le professeur a précisé que l'apprentissage doit utiliser la voie froide batch et que la taille doit rester supportable par le cluster.
- Échantillon d'entraînement retenu : **200 000 lignes** prélevées dans le CSV batch (graine 42), soit **train = 139 838 / validation = 30 016 / test = 30 146**, avec **27 fraudes dans le test**.
- L'historique Parquet issu du flux Kafka (**/data/raw/stream**, 200 000 lignes, 147 fraudes) reste utilisé pour la démonstration streaming ; il n'est **plus utilisé pour l'entraînement** (retour du professeur).

![S02 — Provenance et volume du CSV](screenshots/S02_donnees_csv.png)

### 1.3 Schéma d'un événement
Le CSV batch contient les colonnes source suivantes ; le producteur (`ingestion/streaming/producer_paysim.py`) lit chaque ligne et publie un JSON dans le topic Kafka `raw-stream` en ajoutant `transaction_id`, `kafka_ts` et `ingest_ts` :

| Champ | Type | Rôle |
|---|---|---|
| `transaction_id` | string | identifiant ajouté par le producteur (absent du CSV) |
| `step` | integer | pas de temps PaySim (1–744) ; `hour = step % 24` |
| `type` | string | type d'opération (PAYMENT, TRANSFER, CASH_OUT, CASH_IN, DEBIT) |
| `amount` | double | montant de la transaction |
| `nameOrig`, `nameDest` | string | identifiants à forte cardinalité (non utilisés comme features) |
| `oldbalanceOrg`, `newbalanceOrig` | double | soldes de l'expéditeur |
| `oldbalanceDest`, `newbalanceDest` | double | soldes du destinataire |
| `isFraud` | integer | **cible** |
| `isFlaggedFraud` | integer | indicateur exclu (risque de fuite d'information) |
| `kafka_ts`, `ingest_ts` | timestamp | horodatages ajoutés par le streaming (absents du CSV) |

Variables explicatives retenues : `type_idx`, `amount`, `oldbalanceOrg`, `newbalanceOrig`, `oldbalanceDest`, `newbalanceDest`, `hour`. Elles sont toutes connues au moment de la prédiction, conformément à l'exigence de la fiche.

## 2. Architecture et lancement

### 2.1 Topologie Docker
| Conteneur | Rôle | Versions |
|---|---|---|
| `hadoop-master` | NameNode, SecondaryNameNode, ResourceManager | Hadoop 3 |
| `hadoop-slave1`, `hadoop-slave2` | DataNodes, NodeManagers | Hadoop 3 |
| `kafka` | Broker KRaft, topics `raw-stream`, `dlq-stream`, `results-stream` | Kafka 3.7.2 |
| Spark | jobs PySpark sur YARN | Spark 3.5.0, Python 3.10, Java 8 |

Réseau Docker : `hadoopnet`. Réplication HDFS = 2, volumes persistants distincts. Le schéma complet est dans `docs/architecture.png`.

![S03 — Conteneurs actifs](screenshots/S03_docker_ps.png)  
![S04 — Processes Hadoop sur le master](screenshots/S04_jps_master.png)  
![S05 — Processes Hadoop sur les workers](screenshots/S05_jps_slaves.png)  
![S06 — Santé HDFS](screenshots/S06_hdfs_report.png)  
![S07 — Topics Kafka](screenshots/S07_kafka_topics.png)

### 2.2 Démarrage et flux
Commandes de démarrage (README) :
```bash
docker start hadoop-master hadoop-slave1 hadoop-slave2 kafka
docker exec -it hadoop-master start-all.sh
```

Flux froid (batch) : `data/paysim.csv` → HDFS `/data/raw/batch` via `ingestion/batch/load_paysim_to_hdfs.sh`.  
Flux chaud (streaming) : producteur Python → Kafka `raw-stream` → Spark Structured Streaming (`ingestion/streaming/spark_ingest.py`) → Parquet HDFS `/data/raw/stream`, avec checkpoints dans `/data/checkpoints/raw-stream`.  
Analytique : `analytics/batch_indicators.py` lit l'historique Parquet et écrit `/data/processed/indicators_by_type` et `/data/processed/summary`.  
ML : `analytics/train_fraud_model.py` lit le **CSV batch HDFS** (voie froide) et écrit le modèle versionné et les métriques. La voie chaude (Kafka → Parquet) est réservée à l'inférence temps réel, comme indiqué par le professeur.

Le connecteur Kafka Spark est résolu au lancement avec `--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0` ; le producteur utilise `localhost:9092` et Spark l'adresse interne `kafka:29092`.

![S08 — Données batch dans HDFS](screenshots/S08_batch_hdfs.png)  
![S09 — Fichiers Parquet du flux](screenshots/S09_stream_files.png)  
![S10 — Volume du flux et des checkpoints](screenshots/S10_stream_count.png)  
![S11 — Checkpoints de reprise](screenshots/S11_checkpoints.png)

### 2.3 Robustesse
- Checkpoint HDFS pour reprendre après redémarrage sans perdre les offsets.
- Dead-letter locale : `data/failed/failed_paysim.log` pour les messages en échec.
- Sémantics **at-least-once** : pas d'idempotence applicative, donc doublons possibles en cas de rejeu.

## 3. Analyse batch et ML

### 3.1 Indicateurs batch
`analytics/batch_indicators.py` calcule par `type` : nombre de lignes, nombre de fraudes, taux de fraude, ainsi qu'un résumé global (`summary`) dans HDFS.

![S12 — Résultats batch dans HDFS](screenshots/S12_batch_indicators.png)

### 3.2 Pipeline ML et protocole d'évaluation
Pipeline Spark ML : `StringIndexer(type → type_idx, handleInvalid="keep")` → `VectorAssembler` → `StandardScaler` → classifieur. Le job lit `/data/raw/batch/paysim.csv` avec un schéma explicite et prélève 200 000 lignes adaptées au cluster.

- Découpage : **70 % train / 15 % validation / 15 % test**, graine 42 (139 838 / 30 016 / 30 146 ; 27 fraudes dans le test).
- Transformations apprises **uniquement sur le train**.
- Trois techniques comparées : LogisticRegression, RandomForest, DecisionTree.
- Tuning obligatoire : LogisticRegression sur `regParam ∈ {0,0 ; 0,01 ; 0,1}`, sélection sur l'AUC de validation.
- Meilleur modèle ré-entraîné sur `train + validation`, puis évalué **une seule fois** sur le test.
- Référence simple : classifieuse majoritaire (toujours 0).
- Métriques : matrice de confusion, précision, rappel, F1 (classe fraude), AUC et accuracy.
- Sauvegarde : `/models/fraud/<version>/model`, `metadata.json`, pointeur `/models/fraud/LATEST`.
- Vérification : rechargement du `PipelineModel` et scoring de 10 lignes de test.

### 3.3 Résultats réels (exécution du 3 décembre 2026, source batch)
Lignes : total = 200 000, train = 139 838, validation = 30 016, test = 30 146, **fraudes test = 27**.

Tuning LogisticRegression (validation) :

| regParam | AUC | F1 |
|---|---|---|
| 0,0 | 0,9470 | 0,7660 |
| 0,01 | 0,9576 | 0,2069 |
| 0,1 | 0,9559 | 0,0000 |

Métriques de validation :

| Modèle | AUC | Accuracy | Précision | Rappel | F1 | TN | FP | FN | TP |
|---|---|---|---|---|---|---|---|---|---|
| LogisticRegression | 0,9470 | 0,9996 | 0,8571 | 0,6923 | 0,7660 | 29987 | 3 | 8 | 18 |
| RandomForest | 0,9994 | 0,9998 | 1,0000 | 0,7308 | 0,8444 | 29990 | 0 | 7 | 19 |
| DecisionTree | 0,8081 | 0,9997 | 0,9048 | 0,7308 | 0,8085 | 29988 | 2 | 7 | 19 |
| LogisticRegression_tuned | 0,9576 | 0,9992 | 1,0000 | 0,1154 | 0,2069 | 29990 | 0 | 23 | 3 |

Métriques de test :

| Modèle | AUC | Accuracy | Précision | Rappel | F1 | TN | FP | FN | TP |
|---|---|---|---|---|---|---|---|---|---|
| Baseline (majorité) | n/a | 0,9991 | 0,0000 | 0,0000 | 0,0000 | 30119 | 0 | 27 | 0 |
| LogisticRegression | 0,8587 | 0,9993 | 0,7059 | 0,4444 | 0,5455 | 30114 | 5 | 15 | 12 |
| RandomForest | 0,9915 | 0,9996 | 1,0000 | 0,5556 | 0,7143 | 30119 | 0 | 12 | 15 |
| DecisionTree | 0,8763 | 0,9996 | 0,8182 | 0,6667 | 0,7347 | 30115 | 4 | 9 | 18 |
| LogisticRegression_tuned | 0,8740 | 0,9991 | 1,0000 | 0,0370 | 0,0714 | 30119 | 0 | 26 | 1 |
| **Final_RandomForest** | **0,9831** | 0,9996 | 1,0000 | 0,5926 | 0,7442 | 30119 | 0 | 11 | 16 |

**Modèle retenu : RandomForest** (meilleur AUC de validation, 0,9994), version `20261203_081623`.

![S13 — Sortie complète du job spark-submit](screenshots/S13_ml_training.png)  
![S14 — Tableau des métriques via spark-sql](screenshots/S14_ml_metrics_sql.png)  
![S15 — Modèle versionné et pointeur LATEST](screenshots/S15_model_artifacts.png)  
![S16 — Metadata du modèle](screenshots/S16_model_metadata.png)  
![S17 — Dossier du PipelineModel sauvegardé](screenshots/S17_model_dir.png)  
![S18 — Interface YARN / Spark UI pendant le job](screenshots/S18_spark_ui.png)

### 3.4 Interprétation et limites
- L'accuracy reste trompeuse (≈ 0,999) à cause du déséquilibre extrême : la baseline majoritaire obtient 0,9991 sans détecter aucune fraude. Le couple précision/rappel/F1 est donc l'évaluation pertinente, comme demandé par la fiche.
- Le modèle final a une **précision parfaite sur le test** (0 faux positif) et un **rappel de 0,5926** (16 fraudes détectées sur 27, 11 faux négatifs) pour un F1 de 0,7442 et un AUC de 0,9831 : nette amélioration par rapport à l'exécution précédente sur l'historique streaming.
- DecisionTree a le meilleur rappel test (0,6667) et 18 vrais positifs, mais 4 faux positifs et un AUC plus faible (0,8763) ; le choix par AUC de validation privilégie RandomForest, qui n'a aucun faux positif.
- Le tuning montre un risque de sur-régularisation : `regParam=0,1` donne un F1 nul sur la validation (1 seule fraude détectée), alors que `regParam=0,0` donne le meilleur F1 (0,7660). Le meilleur AUC de validation est toutefois obtenu avec `regParam=0,01`.
- Effectifs : l'échantillon contient environ 258 fraudes sur 200 000 lignes ; le test en contient 27. Les métriques restent donc sujettes à incertitude. La taille de 200 000 lignes a été choisie comme simulation supportable par le cluster, conformément au retour du professeur (pas de minimum imposé).
- Aucune fuite d'information : `nameOrig`, `nameDest` et `isFlaggedFraud` sont exclus ; les transformations sont ajustées sur le train uniquement.

## 4. Streaming et restitution (état actuel)

**Réalisé :** producteur Kafka, ingestion Structured Streaming, archive Parquet, checkpoints, DLQ local, topics `raw-stream`, `dlq-stream`, `results-stream`.

![S19 — Détail du topic raw-stream](screenshots/S19_kafka_describe.png)

**Non réalisé à ce jour (à traiter en semaine 4+) :** job d'inférence hot-path (`streaming/inference.py`) chargeant `/models/fraud/LATEST`, écriture des prédictions en base (PostgreSQL/MongoDB) et tableau de bord Streamlit avec actualisation automatique, test de reprise et test DLQ complet. Ces points sont explicitement indiqués comme pendants dans `docs/roadmap.md`.

## 5. Contributions individuelles des quatre étudiants

Tableau à compléter obligatoirement par l'équipe (nom + tâches réellement effectuées) conformément à la section 9 de la fiche :

| Étudiant | Nom et prénom | Tâches effectivement réalisées | Livrables correspondants |
|---|---|---|---|
| 1 | À compléter | À compléter | À compléter |
| 2 | À compléter | À compléter | À compléter |
| 3 | À compléter | À compléter | À compléter |
| 4 | À compléter | À compléter | À compléter |

Modules susceptibles d'être répartis (à attribuer selon le travail réel) : infrastructure Docker/Hadoop/Kafka, producteur + ingestion streaming, batch analytics, entraînement/évaluation ML, documentation et démonstration. Le travail d'intégration, de vérification et de documentation doit être indiqué comme collectif.

## 6. Bilan et reproductibilité

- **Terminé :** démarrage du cluster, ingestion batch et streaming, stockage HDFS, indicateurs batch, pipeline ML complet (3 techniques + tuning + baseline + métriques + versioning + reload check). L'exécution ML corrigée du 3 décembre 2026, sur la voie froide batch, est réussie (`reload check: OK`).
- **En attente :** inférence temps réel (voie chaude Kafka, conformément au retour du professeur), restitution base + dashboard, docker-compose.yml reproductible, tests de reprise, vidéo de 10 minutes, rapport final PDF.
- **Reproductibilité :** `README.md`, `.env.example`, `requirements.txt`, `docs/ARCHITECTURE.md`, `docs/roadmap.md`, `docs/COURSE_SUMMARY.md` et `scripts/capture_screenshots.sh`.
- **Limite documentée :** entraînement sur 200 000 lignes prélevées dans le CSV batch (6 362 620 lignes au total), taille choisie pour le cluster simulé ; l'impact sur le rappel est discuté en 3.4. Le professeur a confirmé qu'il n'y a pas de minimum de lignes pour cette simulation.

## Annexe A — Commandes pour toutes les captures d'écran

Les captures sont à enregistrer dans `docs/screenshots/` sous les noms indiqués. La commande `bash scripts/capture_screenshots.sh` affiche chaque section et sauvegarde la sortie texte correspondante ; il suffit alors de prendre la capture du terminal et de la renommer comme indiqué. Pour relancer les jobs lourds (producteur, streaming, analytics, ML), voir la section « jobs lourds » du script.

| Capture | Commande à lancer | Fichier image |
|---|---|---|
| S01 | `git status --short && git log --oneline -8` | `S01_repo_git.png` |
| S02 | `head -3 data/paysim.csv; wc -l data/paysim.csv; du -h data/paysim.csv` | `S02_donnees_csv.png` |
| S03 | `docker ps --format '{{.Names}}\t{{.Status}}' \| grep -E 'hadoop\|kafka'` | `S03_docker_ps.png` |
| S04 | `docker exec hadoop-master jps` | `S04_jps_master.png` |
| S05 | `docker exec hadoop-slave1 jps; docker exec hadoop-slave2 jps` | `S05_jps_slaves.png` |
| S06 | `docker exec hadoop-master hdfs dfsadmin -report \| grep -E 'Live datanodes\|DFS Remaining\|Missing blocks'` | `S06_hdfs_report.png` |
| S07 | `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list` | `S07_kafka_topics.png` |
| S08 | `docker exec hadoop-master hdfs dfs -ls -h /data/raw/batch` | `S08_batch_hdfs.png` |
| S09 | `docker exec hadoop-master hdfs dfs -ls -h /data/raw/stream \| head -20` | `S09_stream_files.png` |
| S10 | `docker exec hadoop-master hdfs dfs -count -h /data/raw/stream` | `S10_stream_count.png` |
| S11 | `docker exec hadoop-master hdfs dfs -ls -h /data/checkpoints/raw-stream` | `S11_checkpoints.png` |
| S12 | `docker exec hadoop-master hdfs dfs -ls -h /data/processed/indicators_by_type /data/processed/summary` | `S12_batch_indicators.png` |
| S13 | `docker exec -it hadoop-master spark-submit /tmp/train_fraud_model.py` | `S13_ml_training.png` |
| S14 | `docker exec hadoop-master spark-sql -S -e "SELECT model, eval_set, round(auc,4) AS auc, round(precision,4) AS prec, round(recall,4) AS rec, round(f1,4) AS f1, tp, fp, fn, tn FROM parquet.\`/data/processed/ml_metrics\` ORDER BY eval_set, model"` | `S14_ml_metrics_sql.png` |
| S15 | `docker exec hadoop-master hdfs dfs -ls -h /models/fraud; docker exec hadoop-master hdfs dfs -cat /models/fraud/LATEST` | `S15_model_artifacts.png` |
| S16 | `docker exec hadoop-master hdfs dfs -cat /models/fraud/20261203_081623/metadata.json` | `S16_model_metadata.png` |
| S17 | `docker exec hadoop-master hdfs dfs -ls -h /models/fraud/20261203_081623/model` | `S17_model_dir.png` |
| S18 | Ouvrir `http://localhost:8088` (YARN) pendant le job S13 | `S18_spark_ui.png` |
| S19 | `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic raw-stream` | `S19_kafka_describe.png` |

Pour la capture S13, le terminal de l'exécution réussie contient `rows: total=200000 train=139838 validation=30016 test=30146 test_fraud=27`, les tables `Validation metrics` / `Test metrics`, `model saved to /models/fraud/20261203_081623/model`, `latest version: 20261203_081623` et `reload check: OK` : une capture de cette sortie suffit, il n'est pas obligatoire de relancer le job.
