"""Spark SQL analytics on the cold path (knowledge extraction).

Registers the HDFS history as temporary views and answers business questions
with plain Spark SQL. Results are written as Parquet under /data/processed/sql/
and then loaded into PostgreSQL by restitution/load_indicators.py.

Views:
  transactions  -> batch history /data/raw/batch/paysim.csv
  predictions   -> hot-path output /data/processed/predictions (if present)

Run on the cluster:
  docker cp analytics/sql_insights.py hadoop-master:/tmp/sql_insights.py
  docker exec -it hadoop-master spark-submit /tmp/sql_insights.py
"""
import argparse

from pyspark.sql import SparkSession

QUERIES = {
    # Q1 - fraud concentration by transaction type.
    "fraud_by_type": """
        SELECT type,
               COUNT(*)                       AS tx_count,
               SUM(isFraud)                   AS fraud_count,
               ROUND(SUM(isFraud) / COUNT(*), 6) AS fraud_rate,
               ROUND(SUM(CASE WHEN isFraud = 1 THEN amount ELSE 0 END), 2)
                                              AS fraud_amount
        FROM transactions
        GROUP BY type
        ORDER BY fraud_count DESC
    """,
    # Q2 - hour-of-day profile (step = 1 hour of simulation).
    "fraud_by_hour": """
        SELECT CAST(step % 24 AS INT)         AS hour,
               COUNT(*)                       AS tx_count,
               SUM(isFraud)                   AS fraud_count,
               ROUND(SUM(isFraud) / COUNT(*), 6) AS fraud_rate
        FROM transactions
        GROUP BY CAST(step % 24 AS INT)
        ORDER BY hour
    """,
    # Q3 - fraud by amount bucket.
    "fraud_by_amount": """
        SELECT bucket,
               MIN(bucket_order)              AS bucket_order,
               COUNT(*)                       AS tx_count,
               SUM(isFraud)                   AS fraud_count,
               ROUND(SUM(isFraud) / COUNT(*), 6) AS fraud_rate
        FROM (
            SELECT isFraud,
                   CASE WHEN amount < 1000    THEN '< 1k'
                        WHEN amount < 10000   THEN '1k-10k'
                        WHEN amount < 100000  THEN '10k-100k'
                        WHEN amount < 1000000 THEN '100k-1M'
                        ELSE '>= 1M' END      AS bucket,
                   CASE WHEN amount < 1000    THEN 1
                        WHEN amount < 10000   THEN 2
                        WHEN amount < 100000  THEN 3
                        WHEN amount < 1000000 THEN 4
                        ELSE 5 END            AS bucket_order
            FROM transactions
        ) t
        GROUP BY bucket
        ORDER BY bucket_order
    """,
    # Q4 - origin accounts emptied by the transaction (typical fraud pattern).
    "balance_patterns": """
        SELECT CASE WHEN oldbalanceOrg > 0 AND newbalanceOrig = 0
                    THEN 'compte_vide' ELSE 'solde_restant' END AS pattern,
               COUNT(*)                       AS tx_count,
               SUM(isFraud)                   AS fraud_count,
               ROUND(SUM(isFraud) / COUNT(*), 6) AS fraud_rate
        FROM transactions
        WHERE type IN ('TRANSFER', 'CASH_OUT')
        GROUP BY 1
    """,
    # Q5 - destination accounts receiving the most fraudulent money.
    "top_fraud_destinations": """
        SELECT nameDest                       AS name_dest,
               COUNT(*)                       AS fraud_tx,
               ROUND(SUM(amount), 2)          AS fraud_amount
        FROM transactions
        WHERE isFraud = 1
        GROUP BY nameDest
        ORDER BY fraud_amount DESC
        LIMIT 20
    """,
}

PREDICTION_QUERY = """
    SELECT model_version,
           COUNT(*)                                            AS scored,
           SUM(prediction)                                     AS alerts,
           SUM(CASE WHEN prediction = 1 AND is_fraud_actual = 1 THEN 1 ELSE 0 END) AS tp,
           SUM(CASE WHEN prediction = 1 AND is_fraud_actual = 0 THEN 1 ELSE 0 END) AS fp,
           SUM(CASE WHEN prediction = 0 AND is_fraud_actual = 1 THEN 1 ELSE 0 END) AS fn,
           SUM(CASE WHEN prediction = 0 AND is_fraud_actual = 0 THEN 1 ELSE 0 END) AS tn,
           ROUND(AVG(latency_seconds), 3)                      AS avg_latency_s,
           ROUND(PERCENTILE_APPROX(latency_seconds, 0.95), 3)  AS p95_latency_s
    FROM predictions
    GROUP BY model_version
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-path", default="/data/raw/batch/paysim.csv")
    parser.add_argument("--predictions-path",
                        default="/data/processed/predictions")
    parser.add_argument("--output-root", default="/data/processed/sql")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("mWallet-SQL-Insights").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    (spark.read.option("header", True).option("inferSchema", True)
     .csv(args.batch_path).createOrReplaceTempView("transactions"))

    results = dict(QUERIES)
    try:
        spark.read.parquet(args.predictions_path) \
            .createOrReplaceTempView("predictions")
        results["prediction_quality"] = PREDICTION_QUERY
    except Exception as exc:  # noqa: BLE001 - hot path may not have run yet
        print(f"predictions view skipped: {exc}", flush=True)

    for name, sql in results.items():
        frame = spark.sql(sql)
        frame.coalesce(1).write.mode("overwrite").parquet(
            f"{args.output_root}/{name}")
        print(f"== {name} ==", flush=True)
        frame.show(25, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
