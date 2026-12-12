"""Streamlit restitution dashboard for mWallet.

Reads predictions and batch indicators from PostgreSQL. The page refreshes
itself every few seconds so the hot path can be demonstrated live.
"""
import os
import time

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(
    page_title="mWallet — Supervision fraude",
    layout="wide",
)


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


def query(sql, params=None):
    conn = psycopg2.connect(dsn_from_env())
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            columns = [item[0] for item in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=columns)
    finally:
        conn.close()


def fmt_int(value):
    return "n/a" if pd.isna(value) else f"{int(value):,}"


def fmt_float(value, digits=0):
    return "n/a" if pd.isna(value) else f"{float(value):,.{digits}f}"


default_refresh = int(os.getenv("DASHBOARD_REFRESH", "5"))
refresh_options = [5, 10, 30, 0]
refresh_index = (refresh_options.index(default_refresh)
                 if default_refresh in refresh_options else 0)
refresh = st.sidebar.selectbox(
    "Rafraîchissement automatique", refresh_options, index=refresh_index,
    format_func=lambda value: "désactivé" if value == 0 else f"{value} s")
if st.sidebar.button("Rafraîchir maintenant"):
    st.rerun()

# Filtre par version de modèle : par défaut la plus récente, pour ne pas
# mélanger les prédictions de modèles successifs.
try:
    versions = query("SELECT model_version FROM predictions "
                     "GROUP BY model_version ORDER BY max(processed_at) DESC")
    version_options = ["toutes"] + versions["model_version"].tolist()
except Exception:  # noqa: BLE001 - handled below with the main queries
    version_options = ["toutes"]
selected_version = st.sidebar.selectbox(
    "Version du modèle", version_options,
    index=1 if len(version_options) > 1 else 0)
VERSION_FILTER = "(%(v)s = 'toutes' OR model_version = %(v)s)"
P = {"v": selected_version}

st.title("mWallet — Supervision de la fraude")
st.caption("Voie chaude : Kafka → Spark Structured Streaming → ML → "
           "Kafka → PostgreSQL ; voie froide : HDFS → Spark SQL → PostgreSQL.")

try:
    summary = query("SELECT * FROM summary WHERE id = 1")
    stats = query("""
        SELECT count(*) AS total,
               count(*) FILTER (WHERE prediction = 1) AS alerts,
               avg(latency_seconds) AS avg_latency,
               max(processed_at) AS last_seen
        FROM predictions
        WHERE """ + VERSION_FILTER, P)
    alerts = query("""
        SELECT transaction_id, type, amount, fraud_probability,
               model_version, event_ts, processed_at, latency_seconds
        FROM predictions
        WHERE prediction = 1 AND """ + VERSION_FILTER + """
        ORDER BY processed_at DESC
        LIMIT 25
    """, P)
    latest = query("""
        SELECT transaction_id, type, amount, prediction, fraud_probability,
               is_fraud_actual, model_version, processed_at, latency_seconds
        FROM predictions
        WHERE """ + VERSION_FILTER + """
        ORDER BY processed_at DESC
        LIMIT 50
    """, P)
    indicators = query("""
        SELECT type, tx_count, total_amount, fraud_count, fraud_rate
        FROM indicators_by_type
        ORDER BY fraud_rate DESC
    """)
    quality = query("""
        SELECT
            count(*) FILTER (WHERE is_fraud_actual IS NOT NULL) AS labelled,
            count(*) FILTER (WHERE prediction = 1
                             AND is_fraud_actual = 1) AS true_positive,
            count(*) FILTER (WHERE prediction = 1
                             AND is_fraud_actual = 0) AS false_positive,
            count(*) FILTER (WHERE prediction = 0
                             AND is_fraud_actual = 1) AS false_negative,
            count(*) FILTER (WHERE prediction = 0
                             AND is_fraud_actual = 0) AS true_negative
        FROM predictions
        WHERE """ + VERSION_FILTER, P)
    sql_hour = query("SELECT hour, tx_count, fraud_count, fraud_rate "
                     "FROM sql_fraud_by_hour ORDER BY hour")
    sql_amount = query("SELECT bucket, tx_count, fraud_count, fraud_rate "
                       "FROM sql_fraud_by_amount ORDER BY bucket_order")
    sql_patterns = query("SELECT pattern, tx_count, fraud_count, fraud_rate "
                         "FROM sql_balance_patterns ORDER BY pattern")
    sql_dest = query("SELECT name_dest, fraud_tx, fraud_amount "
                     "FROM sql_top_fraud_destinations "
                     "ORDER BY fraud_amount DESC LIMIT 10")
except Exception as exc:  # noqa: BLE001 - show a useful startup message
    st.error(f"PostgreSQL indisponible : {exc}")
    st.stop()

total = int(stats.loc[0, "total"] or 0)
alert_count = int(stats.loc[0, "alerts"] or 0)
avg_latency = stats.loc[0, "avg_latency"]
last_seen = stats.loc[0, "last_seen"]

cols = st.columns(4)
cols[0].metric("Transactions prédites", f"{total:,}")
cols[1].metric("Alertes fraude", f"{alert_count:,}")
cols[2].metric("Taux d'alerte",
               f"{(alert_count / total * 100) if total else 0:.2f} %")
cols[3].metric("Latence moyenne", "n/a" if pd.isna(avg_latency)
               else f"{float(avg_latency):.2f} s")
st.caption(f"Dernière prédiction reçue : {last_seen}")

if not summary.empty:
    row = summary.iloc[0]
    st.subheader("Indicateurs batch (voie froide)")
    batch_cols = st.columns(4)
    batch_cols[0].metric("Transactions historiques", fmt_int(row.total_tx))
    batch_cols[1].metric("Fraudes historiques", fmt_int(row.total_fraud))
    batch_cols[2].metric("Taux de fraude historique",
                         "n/a" if pd.isna(row.fraud_rate)
                         else f"{float(row.fraud_rate) * 100:.3f} %")
    batch_cols[3].metric("Montant total", fmt_float(row.total_amount))

tabs = st.tabs(["Alertes", "Dernières prédictions",
                "Indicateurs par type", "Analyses Spark SQL", "Qualité"])

with tabs[0]:
    if alerts.empty:
        st.info("Aucune alerte pour le moment.")
    else:
        st.dataframe(alerts, use_container_width=True, hide_index=True)

with tabs[1]:
    if latest.empty:
        st.info("Aucune prédiction reçue.")
    else:
        st.dataframe(latest, use_container_width=True, hide_index=True)

with tabs[2]:
    if indicators.empty:
        st.info("Indicateurs batch non chargés. Lancez "
                "`restitution/load_indicators.py`.")
    else:
        chart = indicators.set_index("type")["fraud_rate"]
        st.bar_chart(chart)
        st.dataframe(indicators, use_container_width=True, hide_index=True)

with tabs[3]:
    if sql_hour.empty:
        st.info("Analyses Spark SQL non chargées. Lancez "
                "`analytics/sql_insights.py` puis "
                "`restitution/load_indicators.py`.")
    else:
        left, right = st.columns(2)
        with left:
            st.markdown("**Taux de fraude par heure (step % 24)**")
            st.line_chart(sql_hour.set_index("hour")["fraud_rate"])
        with right:
            st.markdown("**Taux de fraude par tranche de montant**")
            st.bar_chart(sql_amount.set_index("bucket")["fraud_rate"])
        left, right = st.columns(2)
        with left:
            st.markdown("**TRANSFER / CASH_OUT : compte d'origine vidé ?**")
            st.dataframe(sql_patterns, use_container_width=True,
                         hide_index=True)
        with right:
            st.markdown("**Comptes destinataires les plus touchés**")
            st.dataframe(sql_dest, use_container_width=True, hide_index=True)

with tabs[4]:
    if quality.empty or int(quality.loc[0, "labelled"] or 0) == 0:
        st.info("Pas encore de labels ground-truth dans les prédictions.")
    else:
        q = quality.iloc[0]
        tp = int(q.true_positive or 0)
        fp = int(q.false_positive or 0)
        fn = int(q.false_negative or 0)
        tn = int(q.true_negative or 0)
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = (2 * precision * recall / (precision + recall)
              if precision + recall else 0.0)
        qcols = st.columns(4)
        qcols[0].metric("Précision", f"{precision:.3f}")
        qcols[1].metric("Rappel", f"{recall:.3f}")
        qcols[2].metric("F1", f"{f1:.3f}")
        qcols[3].metric("Labels disponibles", f"{int(q.labelled):,}")
        st.write(f"Matrice de confusion : TN={tn}, FP={fp}, FN={fn}, TP={tp}")

if refresh:
    time.sleep(refresh)
    st.rerun()
