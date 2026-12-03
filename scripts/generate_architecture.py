from math import atan2, cos, hypot, sin
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

W, H = 1600, 1050
BG = (247, 249, 252)
GREEN_F = (231, 247, 236)
GREEN_O = (43, 140, 82)
BLUE_F = (231, 241, 253)
BLUE_O = (48, 100, 170)
ORANGE_F = (255, 244, 225)
ORANGE_O = (205, 125, 20)
GRAY = (90, 100, 112)
DARK = (30, 40, 55)

FONT_REG = "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"
FONT_BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"

f_title = ImageFont.truetype(FONT_BOLD, 26)
f_section = ImageFont.truetype(FONT_BOLD, 15)
f_box_title = ImageFont.truetype(FONT_BOLD, 17)
f_body = ImageFont.truetype(FONT_REG, 15)
f_small = ImageFont.truetype(FONT_REG, 13)
f_legend = ImageFont.truetype(FONT_BOLD, 16)


def dashed_rect(d, box, color, width=3, dash=12, gap=7):
    x1, y1, x2, y2 = box
    edges = [((x1, y1), (x2, y1)), ((x2, y1), (x2, y2)),
             ((x2, y2), (x1, y2)), ((x1, y2), (x1, y1))]
    for (sx, sy), (ex, ey) in edges:
        length = hypot(ex - sx, ey - sy)
        ux, uy = (ex - sx) / length, (ey - sy) / length
        pos = 0.0
        while pos < length:
            end = min(pos + dash, length)
            d.line([(sx + ux * pos, sy + uy * pos),
                    (sx + ux * end, sy + uy * end)], fill=color, width=width)
            pos += dash + gap


def arrow(d, pts, color, width=3, head=13):
    d.line(pts, fill=color, width=width, joint="curve")
    (x1, y1), (x2, y2) = pts[-2], pts[-1]
    ang = atan2(y2 - y1, x2 - x1)
    p1 = (x2 + head * cos(ang + 2.5), y2 + head * sin(ang + 2.5))
    p2 = (x2 + head * cos(ang - 2.5), y2 + head * sin(ang - 2.5))
    d.polygon([(x2, y2), p1, p2], fill=color)


def box(d, rect, title, lines, fill, outline, dashed=False):
    x1, y1, x2, y2 = rect
    if dashed:
        d.rectangle(rect, fill=fill)
        dashed_rect(d, rect, outline)
    else:
        d.rounded_rectangle(rect, radius=14, fill=fill, outline=outline, width=3)
    cy = y1 + 20
    d.text(((x1 + x2) / 2, cy), title, font=f_box_title, fill=outline, anchor="mm")
    for line in lines:
        cy += 22
        d.text(((x1 + x2) / 2, cy), line, font=f_body, fill=DARK, anchor="mm")


def section(d, y, text):
    d.text((60, y), text, font=f_section, fill=GRAY)


def label(d, xy, text):
    d.text(xy, text, font=f_small, fill=GRAY, anchor="mm")


im = Image.new("RGB", (W, H), BG)
d = ImageDraw.Draw(im)

d.text((60, 22), "mWallet — Architecture complète du pipeline Big Data",
       font=f_title, fill=DARK)
d.text((60, 58), "État : M1–M3 terminés (batch + streaming + ML) — M4–M5 à implémenter",
       font=f_body, fill=GRAY)

section(d, 90, "1 / SOURCES ET INGESTION")
box(d, (60, 112, 360, 212), "PaySim (source)",
    ["data/paysim.csv", "6 362 620 lignes", "8 213 fraudes (0,129 %)"],
    GREEN_F, GREEN_O)
box(d, (430, 112, 750, 212), "producteur_paysim.py",
    ["rejeu du CSV vers Kafka", "JSON, acks=all, retries", "débit ~2 000 tx/s"],
    BLUE_F, BLUE_O)
box(d, (830, 100, 1190, 222), "Kafka KRaft — hadoopnet",
    ["raw-stream (3 partitions)", "dlq-stream | results-stream", "interne : kafka:29092"],
    BLUE_F, BLUE_O)
box(d, (430, 228, 750, 272), "DLQ local", ["data/failed/failed_paysim.log"],
    BLUE_F, BLUE_O, dashed=True)

section(d, 235, "2 / VOIE FROIDE (BATCH)")
box(d, (60, 280, 380, 460), "HDFS — stockage",
    ["/data/raw/batch/paysim.csv", "/data/raw/stream (Parquet)",
     "/data/processed/...", "/models/fraud", "/data/checkpoints/raw-stream"],
    GREEN_F, GREEN_O)
box(d, (450, 280, 770, 358), "batch_indicators.py",
    ["Spark SQL sur le batch"], GREEN_F, GREEN_O)
box(d, (450, 372, 770, 460), "Indicateurs batch",
    ["/data/processed/indicators_by_type", "/data/processed/summary"],
    GREEN_F, GREEN_O)
box(d, (850, 280, 1190, 375), "train_fraud_model.py",
    ["200 000 lignes du CSV batch", "3 techniques + tuning", "split 70/15/15"],
    GREEN_F, GREEN_O)
box(d, (850, 392, 1190, 492), "Modèle versionné",
    ["/models/fraud/<version>/model", "metadata.json | LATEST",
     "/data/processed/ml_metrics"], GREEN_F, GREEN_O)

section(d, 505, "3 / VOIE CHAUDE (STREAMING)")
box(d, (450, 520, 770, 610), "spark_ingest.py",
    ["Structured Streaming", "Kafka → Parquet HDFS", "checkpoint 30 s"],
    BLUE_F, BLUE_O)
box(d, (450, 630, 770, 720), "Prédictions",
    ["/data/processed/predictions", "Kafka results-stream"],
    ORANGE_F, ORANGE_O, dashed=True)
box(d, (850, 630, 1190, 730), "inference.py (à faire)",
    ["charge /models/fraud/LATEST", "raw-stream → prédictions", "DLQ sur JSON invalide"],
    ORANGE_F, ORANGE_O, dashed=True)

section(d, 742, "4 / RESTITUTION")
box(d, (450, 764, 770, 854), "Base de restitution",
    ["PostgreSQL / MongoDB", "prédictions + indicateurs"],
    ORANGE_F, ORANGE_O, dashed=True)
box(d, (850, 764, 1190, 854), "Tableau de bord",
    ["Streamlit (port 5173)", "actualisation automatique"],
    ORANGE_F, ORANGE_O, dashed=True)

section(d, 900, "5 / INFRASTRUCTURE")
box(d, (60, 922, 1190, 1020), "Cluster Docker — réseau hadoopnet",
    ["hadoop-master : NameNode, SecondaryNameNode, ResourceManager",
     "hadoop-slave1/2 : DataNode + NodeManager (réplication HDFS = 2)",
     "kafka : broker KRaft 3.7.2 | Spark 3.5 sur YARN (driver 2g, 2 executors × 2g)"],
    GREEN_F, GREEN_O)

d.rounded_rectangle((1230, 280, 1580, 560), radius=14, fill=BG, outline=GRAY, width=2)
d.text((1405, 305), "Légende", font=f_legend, fill=DARK, anchor="mm")
for y, fill_c, out_c, is_dashed, text in [
    (338, GREEN_F, GREEN_O, False, "Réalisé (M1–M3)"),
    (372, BLUE_F, BLUE_O, False, "Kafka / streaming (réalisé)"),
    (406, ORANGE_F, ORANGE_O, True, "À implémenter (M4–M5)"),
]:
    swatch = (1250, y - 11, 1276, y + 11)
    if is_dashed:
        d.rectangle(swatch, fill=fill_c)
        dashed_rect(d, swatch, out_c, width=2, dash=6, gap=4)
    else:
        d.rounded_rectangle(swatch, radius=4, fill=fill_c, outline=out_c, width=2)
    d.text((1290, y), text, font=f_body, fill=DARK, anchor="lm")
arrow(d, [(1250, 442), (1276, 442)], GREEN_O, width=2, head=7)
d.text((1290, 442), "Flux de données", font=f_body, fill=DARK, anchor="lm")
d.text((1405, 480), "Cluster : 2 DataNodes", font=f_body, fill=GRAY, anchor="mm")
d.text((1405, 508), "ML : 200 000 lignes, graine 42", font=f_body, fill=GRAY, anchor="mm")

arrow(d, [(360, 162), (430, 162)], GREEN_O)
label(d, (395, 148), "CSV")
arrow(d, [(750, 162), (830, 162)], BLUE_O)
label(d, (790, 148), "JSON")
arrow(d, [(590, 212), (590, 228)], BLUE_O)
arrow(d, [(300, 212), (300, 280)], GREEN_O)
label(d, (325, 246), "batch")
arrow(d, [(380, 330), (450, 330)], GREEN_O)
arrow(d, [(610, 358), (610, 372)], GREEN_O)
arrow(d, [(380, 410), (850, 330)], GREEN_O)
label(d, (615, 350), "CSV batch")
arrow(d, [(1020, 375), (1020, 392)], GREEN_O)
arrow(d, [(850, 222), (790, 222), (790, 565), (770, 565)], BLUE_O)
label(d, (770, 500), "raw-stream")
arrow(d, [(830, 222), (820, 222), (820, 675), (850, 675)], BLUE_O)
arrow(d, [(450, 545), (430, 545), (430, 420), (380, 420)], BLUE_O)
label(d, (405, 480), "Parquet")
arrow(d, [(1020, 492), (1020, 630)], ORANGE_O)
label(d, (1040, 560), "LATEST")
arrow(d, [(850, 675), (770, 675)], ORANGE_O)
label(d, (810, 660), "prédictions")
arrow(d, [(610, 720), (610, 764)], ORANGE_O)
arrow(d, [(450, 416), (400, 416), (400, 809), (450, 809)], BLUE_O)
arrow(d, [(770, 809), (850, 809)], ORANGE_O)

out = Path("docs/architecture.png")
im.save(out)
print(f"saved {out} {im.size[0]}x{im.size[1]}")
