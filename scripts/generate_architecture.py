"""Render docs/architecture.png (run from the project root: python scripts/generate_architecture.py)."""
from math import atan2, cos, sin
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

W, H = 1960, 1120
BG = (248, 250, 253)
DARK = (28, 36, 50)
GRAY = (96, 106, 120)

PALETTE = {
    "cold": ((232, 246, 237), (40, 135, 80)),
    "hot": ((232, 241, 253), (45, 98, 170)),
    "store": ((240, 236, 250), (105, 75, 165)),
    "serve": ((255, 243, 226), (200, 118, 18)),
    "infra": ((238, 240, 244), (90, 100, 115)),
}

FONT_REG = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
FONT_BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"
f_title = ImageFont.truetype(FONT_BOLD, 30)
f_sub = ImageFont.truetype(FONT_REG, 16)
f_lane = ImageFont.truetype(FONT_BOLD, 15)
f_box = ImageFont.truetype(FONT_BOLD, 17)
f_body = ImageFont.truetype(FONT_REG, 14)
f_small = ImageFont.truetype(FONT_REG, 13)

# Columns: sources | ingestion | spark processing | spark ML / inference | serving | UI
C = [(40, 300), (350, 640), (690, 990), (1040, 1340), (1390, 1650), (1700, 1920)]

im = Image.new("RGB", (W, H), BG)
d = ImageDraw.Draw(im)


def cx(i):
    return (C[i][0] + C[i][1]) // 2


def box(rect, title, lines, kind, dashed=False):
    fill, out = PALETTE[kind]
    x1, y1, x2, y2 = rect
    d.rounded_rectangle(rect, radius=14, fill=fill, outline=out, width=3)
    if dashed:
        d.rounded_rectangle((x1 + 5, y1 + 5, x2 - 5, y2 - 5), radius=10, outline=fill, width=2)
    y = y1 + 22
    d.text(((x1 + x2) / 2, y), title, font=f_box, fill=out, anchor="mm")
    for line in lines:
        y += 21
        d.text(((x1 + x2) / 2, y), line, font=f_body, fill=DARK, anchor="mm")


def arrow(pts, kind, label=None, at=None, width=3, head=12, dashed=False):
    color = PALETTE[kind][1]
    if dashed:
        for (sx, sy), (ex, ey) in zip(pts, pts[1:]):
            n = max(1, int(max(abs(ex - sx), abs(ey - sy)) // 14))
            for k in range(0, n, 2):
                a, b = k / n, min((k + 1) / n, 1)
                d.line([(sx + (ex - sx) * a, sy + (ey - sy) * a),
                        (sx + (ex - sx) * b, sy + (ey - sy) * b)], fill=color, width=width)
    else:
        d.line(pts, fill=color, width=width, joint="curve")
    (x1, y1), (x2, y2) = pts[-2], pts[-1]
    ang = atan2(y2 - y1, x2 - x1)
    d.polygon([(x2, y2),
               (x2 + head * cos(ang + 2.6), y2 + head * sin(ang + 2.6)),
               (x2 + head * cos(ang - 2.6), y2 + head * sin(ang - 2.6))], fill=color)
    if label:
        lx, ly = at
        tw = d.textlength(label, font=f_small)
        d.rectangle((lx - tw / 2 - 4, ly - 9, lx + tw / 2 + 4, ly + 9), fill=BG)
        d.text((lx, ly), label, font=f_small, fill=color, anchor="mm")


def lane(y1, y2, text, kind):
    fill, out = PALETTE[kind]
    tint = tuple(int(c * 0.35 + 255 * 0.65) for c in fill)
    d.rounded_rectangle((20, y1, W - 20, y2), radius=18, fill=tint, outline=fill, width=2)
    d.text((40, y1 + 14), text, font=f_lane, fill=out, anchor="lm")


# ---------------------------------------------------------------- header
d.text((40, 30), "mWallet — Big Data pipeline for mobile-money fraud detection",
       font=f_title, fill=DARK)
d.text((40, 70), "Lambda-style architecture: batch (cold) path trains the model, "
       "streaming (hot) path scores transactions in real time",
       font=f_sub, fill=GRAY)
lx = 1330
for i, (kind, text) in enumerate([("cold", "Cold path (batch)"), ("hot", "Hot path (streaming)"),
                                  ("store", "Storage (HDFS)"), ("serve", "Serving")]):
    fill, out = PALETTE[kind]
    x = lx + (i % 2) * 300
    y = 34 + (i // 2) * 30
    d.rounded_rectangle((x, y - 10, x + 26, y + 10), radius=5, fill=fill, outline=out, width=2)
    d.text((x + 36, y), text, font=f_sub, fill=DARK, anchor="lm")

# ---------------------------------------------------------------- lanes
lane(108, 322, "COLD PATH · BATCH", "cold")
lane(536, 812, "HOT PATH · STREAMING", "hot")
lane(838, 1100, "INFRASTRUCTURE · Docker Compose (network hadoopnet) · 10 GB RAM profile", "infra")

# ---------------------------------------------------------------- cold path
ROW1 = (140, 300)
box((C[0][0], ROW1[0], C[0][1], ROW1[1]), "PaySim dataset",
    ["data/paysim.csv (Kaggle)", "6.36 M transactions", "493 MB · 11 columns",
     "8,213 frauds (0.13 %)"], "cold")
box((C[1][0], ROW1[0], C[1][1], ROW1[1]), "load_paysim_to_hdfs.sh",
    ["batch ingestion", "hdfs dfs -put", "→ /data/raw/batch"], "cold")
box((C[2][0], ROW1[0], C[2][1], ROW1[1]), "Batch analytics (Spark)",
    ["batch_indicators.py", "sql_insights.py", "fraud ratio by type / hour",
     "amount & balance patterns"], "cold")
box((C[3][0], ROW1[0], C[3][1], ROW1[1]), "train_fraud_model.py",
    ["Spark ML · 200k-row sample", "LogReg / RandomForest / DTree",
     "tuning · split 70/15/15", "versioned PipelineModel"], "cold")
box((C[4][0], ROW1[0], C[4][1], ROW1[1]), "load_indicators.py",
    ["reads Parquet via WebHDFS", "→ PostgreSQL tables", "indicators · summary · sql_*"],
    "serve")
box((C[5][0], ROW1[0], C[5][1], ROW1[1]), "Streamlit dashboard",
    ["dashboard/app.py", "localhost:8501", "live predictions", "+ batch KPIs, auto-refresh"],
    "serve")

# ---------------------------------------------------------------- storage row
ROW2 = (356, 504)
fill, out = PALETTE["store"]
d.rounded_rectangle((C[1][0], ROW2[0], C[3][1], ROW2[1]), radius=14, fill=fill, outline=out, width=3)
d.text(((C[1][0] + C[3][1]) / 2, ROW2[0] + 22),
       "HDFS data lake — NameNode on hadoop-master · 2 DataNodes · replication 2",
       font=f_box, fill=out, anchor="mm")
zones = [
    (1, ["/data/raw/batch/paysim.csv", "/data/raw/stream (Parquet)", "/data/checkpoints/*"]),
    (2, ["/data/processed/indicators_by_type", "/data/processed/summary", "/data/processed/sql/*"]),
    (3, ["/models/fraud/<version> + LATEST", "/data/processed/ml_metrics",
         "/data/processed/predictions", "/data/dlq/inference"]),
]
for col, lines in zones:
    y = ROW2[0] + 52
    for line in lines:
        d.text((cx(col), y), line, font=f_body, fill=DARK, anchor="mm")
        y += 20
for xa in (C[1][1] + 25, C[2][1] + 25):
    d.line([(xa, ROW2[0] + 40), (xa, ROW2[1] - 10)], fill=(200, 190, 225), width=2)

box((C[0][0], 380, C[0][1], 480), "Local DLQ",
    ["data/failed/*.log", "unparseable CSV rows"], "hot", dashed=True)
box((C[4][0], ROW2[0], C[4][1], ROW2[1]), "PostgreSQL 15",
    ["predictions (idempotent upsert)", "indicators_by_type · summary", "sql_fraud_by_* · ...",
     "port 5432"], "serve")

# ---------------------------------------------------------------- hot path
ROW3 = (572, 700)
box((C[0][0], ROW3[0], C[0][1], ROW3[1]), "producer_paysim.py",
    ["replays CSV as JSON events", "acks=all · retries", "rate-limited (--rate)"], "hot")
box((C[1][0], ROW3[0], C[1][1], ROW3[1]), "Kafka (KRaft 3.7.2)",
    ["topic raw-stream", "3 partitions", "host :9092 · internal :29092"], "hot")
box((C[2][0], ROW3[0], C[2][1], ROW3[1]), "spark_ingest.py",
    ["Structured Streaming", "Kafka → Parquet on HDFS", "checkpoints on HDFS"], "hot")
box((C[3][0], ROW3[0], C[3][1], ROW3[1]), "streaming/inference.py",
    ["loads /models/fraud/LATEST", "scores every micro-batch", "malformed JSON → DLQ"], "hot")
box((C[4][0], ROW3[0], C[4][1], ROW3[1]), "Kafka output topics",
    ["results-stream", "(predictions)", "dlq-stream (bad events)"], "hot")
box((C[5][0], ROW3[0], C[5][1], ROW3[1]), "Restitution sink",
    ["consumer_to_postgres.py", "results-stream → table", "upsert on tx id"], "serve")

# ---------------------------------------------------------------- arrows: cold
arrow([(C[0][1], 220), (C[1][0], 220)], "cold", "CSV", (325, 205))
arrow([(cx(1), ROW1[1]), (cx(1), ROW2[0])], "cold", "put", (cx(1) + 22, 328))
arrow([(cx(2) - 60, ROW2[0]), (cx(2) - 60, ROW1[1])], "cold", "read", (cx(2) - 60, 328))
arrow([(cx(2) + 60, ROW1[1]), (cx(2) + 60, ROW2[0])], "cold", "write", (cx(2) + 60, 328))
arrow([(cx(3) - 60, ROW2[0]), (cx(3) - 60, ROW1[1])], "cold", "read batch", (cx(3) - 60, 328))
arrow([(cx(3) + 60, ROW1[1]), (cx(3) + 60, ROW2[0])], "cold", "save model", (cx(3) + 60, 328))
arrow([(C[3][1], 395), (1365, 395), (1365, 220), (C[4][0], 220)], "serve")
d.text((1376, 334), "WebHDFS", font=f_small, fill=PALETTE["serve"][1], anchor="lm")
arrow([(cx(4), ROW1[1]), (cx(4), ROW2[0])], "serve")
arrow([(C[4][1], 400), (1850, 400), (1850, ROW1[1])], "serve", "SQL", (1850, 345))

# ---------------------------------------------------------------- arrows: hot
arrow([(cx(0), ROW3[0]), (cx(0), 480)], "hot", "bad rows", (cx(0) + 4, 526), dashed=True)
arrow([(C[0][1], 636), (C[1][0], 636)], "hot", "JSON", (325, 621))
arrow([(C[1][1], 616), (C[2][0], 616)], "hot", "raw-stream", (665, 601))
arrow([(cx(1), ROW3[1]), (cx(1), 770), (1015, 770), (1015, 660), (C[3][0], 660)], "hot",
      "raw-stream (2nd consumer group)", (840, 770))
arrow([(cx(2), ROW3[0]), (cx(2), ROW2[1])], "hot", "Parquet", (cx(2), 520))
arrow([(cx(3) - 60, ROW2[1]), (cx(3) - 60, ROW3[0])], "hot", "LATEST model", (cx(3) - 60, 520))
arrow([(cx(3) + 60, ROW3[0]), (cx(3) + 60, ROW2[1])], "hot", "predictions", (cx(3) + 60, 520))
arrow([(C[3][1], 636), (C[4][0], 636)], "hot")
arrow([(C[4][1], 636), (C[5][0], 636)], "serve")
arrow([(cx(5), ROW3[0]), (cx(5), 460), (C[4][1], 460)], "serve", "upsert", (cx(5), 520))

# ---------------------------------------------------------------- infrastructure
infra = [
    ("hadoop-master", ["NameNode · SecondaryNN", "ResourceManager", "Spark drivers (client)", "cap 2.75 GB"]),
    ("hadoop-slave1", ["DataNode", "NodeManager", "YARN 2 GB · executors", "cap 2.5 GB"]),
    ("hadoop-slave2", ["DataNode", "NodeManager", "YARN 2 GB · executors", "cap 2.5 GB"]),
    ("kafka", ["Apache Kafka 3.7.2", "KRaft (no ZooKeeper)", "kafka-init: topics", "cap 768 MB"]),
    ("postgres", ["PostgreSQL 15", "init.sql schema", "shared_buffers 64 MB", "cap 384 MB"]),
    ("restitution + dashboard", ["Python 3.12 image", "Kafka consumer", "Streamlit :8501", "192 + 384 MB"]),
]
n = len(infra)
gap = 24
bw = (W - 80 - gap * (n - 1)) / n
for i, (title, lines) in enumerate(infra):
    x1 = 40 + i * (bw + gap)
    box((x1, 880, x1 + bw, 1010), title, lines, "infra")
d.text((W / 2, 1050),
       "Hadoop 3.3.6 + Spark 3.5.0 on YARN (4 GB cluster: 1 AM + 1 executor of 768 MB per job)  ·  "
       "HDFS & Kafka checkpoints for recovery  ·  DLQ topic + HDFS path for bad events",
       font=f_body, fill=GRAY, anchor="mm")
d.text((W / 2, 1076),
       "Streaming mode: spark_ingest + inference run together  ·  "
       "Batch mode: stop streaming jobs, then run indicators / SQL / ML training",
       font=f_body, fill=GRAY, anchor="mm")

out = Path("docs/architecture.png")
im.save(out, optimize=True)
print(f"saved {out} {im.size[0]}x{im.size[1]}")
