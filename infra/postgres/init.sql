-- mWallet restitution schema (PostgreSQL 15).
-- Idempotent: safe to run on every container start.

CREATE TABLE IF NOT EXISTS predictions (
    transaction_id      TEXT PRIMARY KEY,
    step                INTEGER,
    type                TEXT,
    amount              DOUBLE PRECISION,
    name_orig           TEXT,
    name_dest           TEXT,
    is_fraud_actual     INTEGER,
    prediction          INTEGER NOT NULL,
    fraud_probability   DOUBLE PRECISION,
    model_version       TEXT,
    event_ts            TIMESTAMPTZ,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    latency_seconds     DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_predictions_prediction
    ON predictions (prediction);
CREATE INDEX IF NOT EXISTS idx_predictions_processed_at
    ON predictions (processed_at DESC);

CREATE TABLE IF NOT EXISTS indicators_by_type (
    type            TEXT PRIMARY KEY,
    tx_count        BIGINT,
    total_amount    DOUBLE PRECISION,
    fraud_count     BIGINT,
    fraud_rate      DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS summary (
    id              INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    total_tx        BIGINT,
    total_fraud     BIGINT,
    total_amount    DOUBLE PRECISION,
    fraud_rate      DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO summary (id) VALUES (1)
ON CONFLICT (id) DO NOTHING;

CREATE OR REPLACE VIEW alerts AS
SELECT *
FROM predictions
WHERE prediction = 1;

-- Spark SQL insights (analytics/sql_insights.py -> restitution/load_indicators.py)
CREATE TABLE IF NOT EXISTS sql_fraud_by_hour (
    hour            INTEGER PRIMARY KEY,
    tx_count        BIGINT,
    fraud_count     BIGINT,
    fraud_rate      DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS sql_fraud_by_amount (
    bucket          TEXT PRIMARY KEY,
    bucket_order    INTEGER,
    tx_count        BIGINT,
    fraud_count     BIGINT,
    fraud_rate      DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS sql_balance_patterns (
    pattern         TEXT PRIMARY KEY,
    tx_count        BIGINT,
    fraud_count     BIGINT,
    fraud_rate      DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS sql_top_fraud_destinations (
    name_dest       TEXT PRIMARY KEY,
    fraud_tx        BIGINT,
    fraud_amount    DOUBLE PRECISION
);
