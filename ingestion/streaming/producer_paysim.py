import json, time, logging, uuid, sys, os
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
from config.settings import KAFKA_BOOTSTRAP_HOST, TOPIC_RAW

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("producer")

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BOOTSTRAP_HOST],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all", retries=5, retry_backoff_ms=500,
    max_in_flight_requests_per_connection=1
)

CSV_PATH = "data/paysim.csv"

def send(topic, data):
    try:
        md = producer.send(topic, value=data).get(timeout=10)
        # On n'affiche qu'une ligne sur 100 pour ne pas spammer le terminal
        if md.offset % 100 == 0:
            log.info(f"OK off={md.offset} type={data['type']} amount={data['amount']}")
    except KafkaError as e:
        log.error(f"Failed: {e}")
        with open("data/failed/failed_paysim.log", "a") as f:
            f.write(json.dumps(data) + "\n")

if __name__ == "__main__":
    log.info(f"Lecture de {CSV_PATH} et envoi vers {KAFKA_BOOTSTRAP_HOST}")

    # Lecture par chunks pour ne pas saturer la RAM
    for chunk in pd.read_csv(CSV_PATH, chunksize=100):
        for _, row in chunk.iterrows():
            tx = {
                "transaction_id": str(uuid.uuid4())[:8],
                "step": int(row["step"]),
                "type": str(row["type"]),
                "amount": float(row["amount"]),
                "nameOrig": str(row["nameOrig"]),
                "oldbalanceOrg": float(row["oldbalanceOrg"]),
                "newbalanceOrig": float(row["newbalanceOrig"]),
                "nameDest": str(row["nameDest"]),
                "oldbalanceDest": float(row["oldbalanceDest"]),
                "newbalanceDest": float(row["newbalanceDest"]),
                "isFraud": int(row["isFraud"]),
                "isFlaggedFraud": int(row["isFlaggedFraud"])
            }
            send(TOPIC_RAW, tx)
            time.sleep(0.01) # Environ 100 transactions par seconde
