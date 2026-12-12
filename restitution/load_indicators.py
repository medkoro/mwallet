"""Load batch indicators from HDFS Parquet into PostgreSQL via WebHDFS.

Run after analytics/batch_indicators.py. This keeps the Spark job unchanged and
gives the dashboard a small, relational view of the cold-path indicators.
"""
import argparse
import io
import os
import sys

import pandas as pd
import psycopg2
import pyarrow.parquet as pq
import requests
from psycopg2.extras import execute_values


def dsn_from_env():
    if os.getenv("POSTGRES_DSN"):
        return os.environ["POSTGRES_DSN"]
    return (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
        f"port={os.getenv('POSTGRES_PORT', '5432')} "
        f"dbname={os.getenv('POSTGRES_DB', 'mwallet')} "
        f"user={os.getenv('POSTGRES_USER', 'mwallet')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'mwallet')}"
    )


def list_parquet(base_url, path):
    response = requests.get(
        f"{base_url}{path}", params={"op": "LISTSTATUS"}, timeout=30)
    response.raise_for_status()
    statuses = response.json()["FileStatuses"]["FileStatus"]
    return [item["pathSuffix"] for item in statuses
            if item["type"] == "FILE"
            and item["pathSuffix"].endswith(".parquet")]


def read_parquet_dir(base_url, path):
    files = list_parquet(base_url, path)
    if not files:
        raise RuntimeError(f"no Parquet file under {path}")
    frames = []
    for name in files:
        response = requests.get(
            f"{base_url}{path}/{name}", params={"op": "OPEN"}, timeout=120)
        response.raise_for_status()
        frames.append(pq.read_table(io.BytesIO(response.content)).to_pandas())
    return pd.concat(frames, ignore_index=True)


def load_indicators(conn, frame):
    rows = []
    for row in frame.itertuples(index=False):
        rows.append((
            str(row.type),
            int(row.tx_count),
            float(row.total_amount),
            int(row.fraud_count),
            float(row.fraud_rate),
        ))
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO indicators_by_type (
                type, tx_count, total_amount, fraud_count, fraud_rate, updated_at
            ) VALUES %s
            ON CONFLICT (type) DO UPDATE SET
                tx_count = EXCLUDED.tx_count,
                total_amount = EXCLUDED.total_amount,
                fraud_count = EXCLUDED.fraud_count,
                fraud_rate = EXCLUDED.fraud_rate,
                updated_at = now()
            """,
            rows,
            template="(%s, %s, %s, %s, %s, now())",
        )
    conn.commit()
    return len(rows)


def load_summary(conn, frame):
    row = frame.iloc[0]
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO summary (
                id, total_tx, total_fraud, total_amount, fraud_rate, updated_at
            ) VALUES (1, %s, %s, %s, %s, now())
            ON CONFLICT (id) DO UPDATE SET
                total_tx = EXCLUDED.total_tx,
                total_fraud = EXCLUDED.total_fraud,
                total_amount = EXCLUDED.total_amount,
                fraud_rate = EXCLUDED.fraud_rate,
                updated_at = now()
            """,
            (int(row.total_tx), int(row.total_fraud),
             float(row.total_amount), float(row.fraud_rate)),
        )
    conn.commit()
    return 1


SQL_TABLES = {
    # HDFS result name -> (PostgreSQL table, columns)
    "fraud_by_hour": ("sql_fraud_by_hour",
                      ["hour", "tx_count", "fraud_count", "fraud_rate"]),
    "fraud_by_amount": ("sql_fraud_by_amount",
                        ["bucket", "bucket_order", "tx_count", "fraud_count",
                         "fraud_rate"]),
    "balance_patterns": ("sql_balance_patterns",
                         ["pattern", "tx_count", "fraud_count", "fraud_rate"]),
    "top_fraud_destinations": ("sql_top_fraud_destinations",
                               ["name_dest", "fraud_tx", "fraud_amount"]),
}


def to_python(value):
    """Convert numpy scalars to plain Python values for psycopg2."""
    return value.item() if hasattr(value, "item") else value


def load_sql_results(conn, base_url, root):
    """Replace each Spark SQL result table (small, fully recomputed)."""
    loaded = {}
    for name, (table, columns) in SQL_TABLES.items():
        try:
            frame = read_parquet_dir(base_url, f"{root}/{name}")
        except Exception as exc:  # noqa: BLE001 - job may not have run yet
            print(f"skip {name}: {exc}", flush=True)
            continue
        rows = [tuple(to_python(v) for v in rec)
                for rec in frame[columns].itertuples(index=False)]
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE {table}")
            execute_values(
                cur, f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s",
                rows)
        conn.commit()
        loaded[table] = len(rows)
    return loaded


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--webhdfs-url",
                        default=os.getenv("WEBHDFS_URL",
                                          "http://hadoop-master:9870/webhdfs/v1"))
    parser.add_argument("--indicators-path",
                        default="/data/processed/indicators_by_type")
    parser.add_argument("--summary-path", default="/data/processed/summary")
    parser.add_argument("--sql-root", default="/data/processed/sql")
    parser.add_argument("--init-sql", default=os.getenv(
        "POSTGRES_INIT_SQL", "infra/postgres/init.sql"))
    args = parser.parse_args()

    if os.path.exists(args.init_sql):
        conn = psycopg2.connect(dsn_from_env())
        with conn.cursor() as cur:
            with open(args.init_sql, encoding="utf-8") as handle:
                cur.execute(handle.read())
        conn.commit()
    else:
        conn = psycopg2.connect(dsn_from_env())

    indicators = read_parquet_dir(args.webhdfs_url, args.indicators_path)
    summary = read_parquet_dir(args.webhdfs_url, args.summary_path)
    count = load_indicators(conn, indicators)
    load_summary(conn, summary)
    sql_counts = load_sql_results(conn, args.webhdfs_url, args.sql_root)
    conn.close()
    print(f"loaded {count} indicator rows and 1 summary row", flush=True)
    for table, rows in sql_counts.items():
        print(f"loaded {rows} rows into {table}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"indicator loader failed: {exc}", file=sys.stderr, flush=True)
        raise
