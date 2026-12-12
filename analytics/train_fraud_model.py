"""Train, evaluate and version the mWallet fraud model with Spark ML."""
import argparse
import json
from datetime import datetime, timezone

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (DecisionTreeClassifier,
                                       LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, StringIndexer, VectorAssembler
from pyspark.mllib.evaluation import MulticlassMetrics
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                                StructField, StructType)

BATCH_PATH = "/data/raw/batch/paysim.csv"
MODELS_ROOT = "/models/fraud"
METRICS_PATH = "/data/processed/ml_metrics"
FEATURES = [
    "type_idx", "amount", "oldbalanceOrg", "newbalanceOrig",
    "oldbalanceDest", "newbalanceDest", "hour",
]
SEED = 42
SCHEMA = StructType([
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

parser = argparse.ArgumentParser()
parser.add_argument("--sample-limit", type=int, default=200000)
parser.add_argument("--sample-fraction", type=float, default=1.0)
args = parser.parse_args()

# Profil 10 Go : 2 exécuteurs de 768m (+256m overhead). Les valeurs viennent
# de spark-defaults.conf ; seules les options propres au job sont fixées ici.
spark = (SparkSession.builder.appName("mWallet-Train-Fraud")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def prep_stages():
    return [
        StringIndexer(inputCol="type", outputCol="type_idx",
                      handleInvalid="keep"),
        VectorAssembler(inputCols=FEATURES, outputCol="features_raw"),
        StandardScaler(inputCol="features_raw", outputCol="features"),
    ]


def make_pipeline(classifier):
    return Pipeline(stages=prep_stages() + [classifier])


def evaluate(pred, with_auc=True):
    scored = (pred.select("label", "prediction", "rawPrediction")
              if with_auc else pred.select("label", "prediction"))
    pairs = scored.rdd.map(lambda row: (float(row[1]), float(row[0])))
    metrics = MulticlassMetrics(pairs)
    cm = metrics.confusionMatrix().toArray()
    tn = int(cm[0][0]) if cm.shape[0] > 0 else 0
    fp = int(cm[0][1]) if cm.shape[1] > 1 else 0
    fn = int(cm[1][0]) if cm.shape[0] > 1 else 0
    tp = int(cm[1][1]) if cm.shape[0] > 1 and cm.shape[1] > 1 else 0
    auc = None
    if with_auc:
        auc = BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction",
            metricName="areaUnderROC").evaluate(pred)
    return {
        "auc": float(auc) if auc is not None else None,
        "accuracy": float(metrics.accuracy),
        "precision": float(metrics.precision(1.0)),
        "recall": float(metrics.recall(1.0)),
        "f1": float(metrics.fMeasure(1.0)),
        "tn": tn, "fp": fp, "fn": fn, "tp": tp,
    }


def baseline_metrics(test_df):
    pred = test_df.withColumn("prediction", F.lit(0.0))
    return evaluate(pred, with_auc=False)


def write_hdfs_text(path, text):
    jvm = spark._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration())
    out = fs.create(jvm.org.apache.hadoop.fs.Path(path), True)
    out.write(text.encode("utf-8"))
    out.close()


def print_metrics(title, metrics_by_name):
    print(f"\n=== {title} ===")
    for name, m in metrics_by_name.items():
        auc = "n/a" if m["auc"] is None else f"{m['auc']:.4f}"
        print(
            f"{name:32s} AUC={auc:>6s} ACC={m['accuracy']:.4f} "
            f"PREC={m['precision']:.4f} REC={m['recall']:.4f} "
            f"F1={m['f1']:.4f} "
            f"TN={m['tn']} FP={m['fp']} FN={m['fn']} TP={m['tp']}"
        )


df = spark.read.schema(SCHEMA).option("header", "true").csv(BATCH_PATH)
# Uniform random sample over the WHOLE file. A plain .limit() only returns the
# first HDFS partition (a few consecutive steps), which biases the `hour`
# feature: night hours of a single day then contain almost only fraud.
fraction = args.sample_fraction
if args.sample_limit > 0:
    total_rows = df.count()
    fraction = min(fraction, 1.02 * args.sample_limit / total_rows)
sampled = df.sample(fraction, seed=SEED)
df = sampled.limit(args.sample_limit) if args.sample_limit > 0 else sampled
df = (df.withColumn("label", F.col("isFraud").cast("double"))
        .withColumn("hour", (F.col("step") % 24).cast("double")))
# MEMORY_AND_DISK : l'échantillon déborde sur disque au lieu de faire
# échouer un exécuteur de 768m.
df = df.repartition(4).persist(StorageLevel.MEMORY_AND_DISK)

train, validation, test = df.randomSplit([0.70, 0.15, 0.15], seed=SEED)
print(
    f"rows: total={df.count()} train={train.count()} "
    f"validation={validation.count()} test={test.count()} "
    f"test_fraud={test.filter(F.col('label') == 1.0).count()}"
)

classifiers = {
    "LogisticRegression": LogisticRegression(
        featuresCol="features", labelCol="label", maxIter=20),
    "RandomForest": RandomForestClassifier(
        featuresCol="features", labelCol="label", numTrees=30, seed=SEED,
        maxMemoryInMB=128),
    "DecisionTree": DecisionTreeClassifier(
        featuresCol="features", labelCol="label", maxDepth=8, seed=SEED),
}

validation_metrics = {}
validation_models = {}
for name, classifier in classifiers.items():
    model = make_pipeline(classifier).fit(train)
    metrics = evaluate(model.transform(validation))
    validation_models[name] = model
    validation_metrics[name] = metrics

best_reg, best_tuned_model, best_tuned_metrics = None, None, None
for reg in [0.0, 0.01, 0.1]:
    classifier = LogisticRegression(
        featuresCol="features", labelCol="label", maxIter=20, regParam=reg)
    model = make_pipeline(classifier).fit(train)
    metrics = evaluate(model.transform(validation))
    print(f"tuning LogisticRegression regParam={reg}: "
          f"AUC={metrics['auc']:.4f} F1={metrics['f1']:.4f}")
    if best_tuned_metrics is None or \
            (metrics["auc"] or 0.0) > (best_tuned_metrics["auc"] or 0.0):
        best_reg = reg
        best_tuned_model = model
        best_tuned_metrics = metrics

validation_metrics["LogisticRegression_tuned"] = best_tuned_metrics

candidates = {
    "RandomForest": validation_metrics["RandomForest"],
    "DecisionTree": validation_metrics["DecisionTree"],
    "LogisticRegression_tuned": best_tuned_metrics,
}
best_name = max(candidates, key=lambda n: candidates[n]["auc"] or -1.0)
print(f"selected model: {best_name} "
      f"(regParam={best_reg if best_name == 'LogisticRegression_tuned' else 'n/a'})")

if best_name == "LogisticRegression_tuned":
    final_classifier = LogisticRegression(
        featuresCol="features", labelCol="label", maxIter=20,
        regParam=best_reg)
elif best_name == "RandomForest":
    final_classifier = RandomForestClassifier(
        featuresCol="features", labelCol="label", numTrees=30, seed=SEED,
        maxMemoryInMB=128)
else:
    final_classifier = DecisionTreeClassifier(
        featuresCol="features", labelCol="label", maxDepth=8, seed=SEED)

final_model = make_pipeline(final_classifier).fit(
    train.unionByName(validation))
final_test_metrics = evaluate(final_model.transform(test))

test_metrics = {"Baseline (majority)": baseline_metrics(test)}
for name, model in validation_models.items():
    test_metrics[name] = evaluate(model.transform(test))
test_metrics["LogisticRegression_tuned"] = evaluate(
    best_tuned_model.transform(test))
test_metrics[f"Final_{best_name}"] = final_test_metrics

print_metrics("Validation metrics", validation_metrics)
print_metrics("Test metrics", test_metrics)

rows = []


def add_metrics(name, split, m):
    rows.append((
        name, split, m["auc"], m["accuracy"], m["precision"], m["recall"],
        m["f1"], m["tn"], m["fp"], m["fn"], m["tp"],
    ))


for name, metrics in validation_metrics.items():
    add_metrics(name, "validation", metrics)
for name, metrics in test_metrics.items():
    add_metrics(name, "test", metrics)

schema = StructType([
    StructField("model", StringType(), False),
    StructField("eval_set", StringType(), False),
    StructField("auc", DoubleType(), True),
    StructField("accuracy", DoubleType(), False),
    StructField("precision", DoubleType(), False),
    StructField("recall", DoubleType(), False),
    StructField("f1", DoubleType(), False),
    StructField("tn", LongType(), False),
    StructField("fp", LongType(), False),
    StructField("fn", LongType(), False),
    StructField("tp", LongType(), False),
])
spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(
    METRICS_PATH)

version = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
version_dir = f"{MODELS_ROOT}/{version}"
model_path = f"{version_dir}/model"
metadata_path = f"{version_dir}/metadata.json"
latest_path = f"{MODELS_ROOT}/LATEST"

jvm = spark._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(
    spark._jsc.hadoopConfiguration())
fs.mkdirs(jvm.org.apache.hadoop.fs.Path(version_dir))

final_model.write().overwrite().save(model_path)

metadata = {
    "version": version,
    "created_at": datetime.now(timezone.utc).isoformat(),
    "dataset": BATCH_PATH,
    "sample_fraction": fraction,
    "sample_limit": args.sample_limit,
    "seed": SEED,
    "label": "isFraud",
    "features": FEATURES,
    "split": {"train": 0.70, "validation": 0.15, "test": 0.15},
    "techniques": ["LogisticRegression", "RandomForest", "DecisionTree"],
    "tuning": {
        "technique": "LogisticRegression",
        "param": "regParam",
        "values": [0.0, 0.01, 0.1],
        "best": best_reg,
    },
    "selection_metric": "validation AUC",
    "selected_model": best_name,
    "model_path": model_path,
    "test_metrics": final_test_metrics,
}
write_hdfs_text(metadata_path, json.dumps(metadata, indent=2))
write_hdfs_text(latest_path, version)

print(f"model saved to {model_path}")
print(f"metadata saved to {metadata_path}")
print(f"metrics saved to {METRICS_PATH}")
print(f"latest version: {version}")

loaded = PipelineModel.load(model_path)
loaded.transform(test.limit(10)).select(
    "label", "prediction", "probability").show(10, truncate=False)
print("reload check: OK")

spark.stop()
