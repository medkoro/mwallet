import json, time, logging, uuid, sys, os, argparse
import pandas as pd
from kafka import KafkaProducer

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config.settings import KAFKA_BOOTSTRAP_HOST, TOPIC_RAW

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("producer")

ap = argparse.ArgumentParser()
ap.add_argument("--rate", type=int, default=2000, help="target tx/sec")
ap.add_argument("--limit", type=int, default=500_000, help="max rows to send (0 = all)")
ap.add_argument("--loop", action="store_true", help="replay forever (for continuous streaming demo)")
args = ap.parse_args()

CSV_PATH = "data/paysim.csv"
FAILED = "data/failed/failed_paysim.log"
os.makedirs(os.path.dirname(FAILED), exist_ok=True)

def make_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP_HOST],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all", retries=5, retry_backoff_ms=500,
        linger_ms=20, batch_size=64 * 1024, compression_type="gzip",
    )

def on_error(data):
    def _cb(exc):
        log.error(f"Failed: {exc}")
        with open(FAILED, "a") as f:
            f.write(json.dumps(data) + "\n")
    return _cb

def run():
    producer = make_producer()
    sent, t0 = 0, time.time()
    for chunk in pd.read_csv(CSV_PATH, chunksize=1000):
        for r in chunk.itertuples(index=False):
            tx = {
                "transaction_id": str(uuid.uuid4()),
                "step": int(r.step), "type": r.type, "amount": float(r.amount),
                "nameOrig": r.nameOrig, "oldbalanceOrg": float(r.oldbalanceOrg),
                "newbalanceOrig": float(r.newbalanceOrig), "nameDest": r.nameDest,
                "oldbalanceDest": float(r.oldbalanceDest),
                "newbalanceDest": float(r.newbalanceDest),
                "isFraud": int(r.isFraud), "isFlaggedFraud": int(r.isFlaggedFraud),
            }
            producer.send(TOPIC_RAW, value=tx).add_errback(on_error(tx))  # async
            sent += 1
            if args.limit and sent >= args.limit:
                producer.flush(); producer.close(); return sent
        # rate control: one sleep per chunk, not per row
        expected = sent / args.rate
        elapsed = time.time() - t0
        if expected > elapsed:
            time.sleep(expected - elapsed)
        if sent % 50_000 == 0:
            log.info(f"sent={sent} rate={sent/(time.time()-t0):.0f} tx/s")
    producer.flush()
    producer.close()
    return sent

if __name__ == "__main__":
    while True:
        n = run()
        log.info(f"Done: {n} messages")
        if not args.loop:
            break