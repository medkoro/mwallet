"""Consume inference results from Kafka and persist them in PostgreSQL.

The Spark inference job writes alerts/predictions to `results-stream`. This
consumer is intentionally outside Spark so that the restitution layer stays
simple, idempotent and restart-safe: rows are upserted by transaction_id and
Kafka offsets are committed only after the database transaction commits.
"""
import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaConsumer
from psycopg2.extras import execute_values

RUNNING = True


def stop(_signum, _frame):
    global RUNNING
    RUNNING = False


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


def connect_db(dsn, init_sql, retries=30):
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            conn = psycopg2.connect(dsn)
            conn.autocommit = False
            if init_sql and os.path.exists(init_sql):
                with conn.cursor() as cur:
                    with open(init_sql, encoding="utf-8") as handle:
                        cur.execute(handle.read())
                conn.commit()
            return conn
        except Exception as exc:  # noqa: BLE001 - retry on startup
            last_error = exc
            print(f"postgres not ready ({attempt}/{retries}): {exc}",
                  file=sys.stderr, flush=True)
            time.sleep(2)
    raise RuntimeError(f"cannot connect to PostgreSQL: {last_error}")


def as_timestamp(value):
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    text = str(value).replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(text)
    except ValueError:
        return None


def insert_rows(conn, rows):
    if not rows:
        return 0
    values = [
        (
            row.get("transaction_id"),
            row.get("step"),
            row.get("type"),
            row.get("amount"),
            row.get("name_orig"),
            row.get("name_dest"),
            row.get("is_fraud_actual"),
            int(row.get("prediction", 0)),
            row.get("fraud_probability"),
            row.get("model_version"),
            as_timestamp(row.get("event_ts")),
            as_timestamp(row.get("processed_at")) or datetime.now(timezone.utc),
            row.get("latency_seconds"),
        )
        for row in rows
        if row.get("transaction_id")
    ]
    if not values:
        return 0
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO predictions (
                transaction_id, step, type, amount, name_orig, name_dest,
                is_fraud_actual, prediction, fraud_probability, model_version,
                event_ts, processed_at, latency_seconds
            ) VALUES %s
            ON CONFLICT (transaction_id) DO UPDATE SET
                step = EXCLUDED.step,
                type = EXCLUDED.type,
                amount = EXCLUDED.amount,
                name_orig = EXCLUDED.name_orig,
                name_dest = EXCLUDED.name_dest,
                is_fraud_actual = EXCLUDED.is_fraud_actual,
                prediction = EXCLUDED.prediction,
                fraud_probability = EXCLUDED.fraud_probability,
                model_version = EXCLUDED.model_version,
                event_ts = EXCLUDED.event_ts,
                processed_at = EXCLUDED.processed_at,
                latency_seconds = EXCLUDED.latency_seconds
            """,
            values,
            page_size=500,
        )
    conn.commit()
    return len(values)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP_HOST",
                                          "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("TOPIC_RESULTS",
                                                    "results-stream"))
    parser.add_argument("--group-id", default="mwallet-restitution")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--idle-timeout", type=float, default=5.0)
    parser.add_argument("--once", action="store_true",
                        help="drain available messages then exit")
    parser.add_argument("--init-sql", default=os.getenv(
        "POSTGRES_INIT_SQL", "infra/postgres/init.sql"))
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    conn = connect_db(dsn_from_env(), args.init_sql)
    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=args.group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=args.batch_size,
    )
    print(f"consuming {args.topic} at {args.bootstrap_servers}", flush=True)

    idle_since = None
    total = 0
    while RUNNING:
        records = consumer.poll(timeout_ms=1000,
                                max_records=args.batch_size)
        rows = []
        for messages in records.values():
            for message in messages:
                try:
                    rows.append(json.loads(message.value.decode("utf-8")))
                except (ValueError, UnicodeDecodeError) as exc:
                    print(f"skipping invalid result: {exc}", flush=True)
        inserted = insert_rows(conn, rows)
        if inserted:
            consumer.commit()
            total += inserted
            idle_since = None
            print(f"stored={inserted} total={total}", flush=True)
        elif args.once:
            idle_since = idle_since or time.time()
            if time.time() - idle_since >= args.idle_timeout:
                break
        else:
            idle_since = time.time()

    consumer.close()
    conn.close()
    print(f"restitution stopped, total stored={total}", flush=True)


if __name__ == "__main__":
    main()
