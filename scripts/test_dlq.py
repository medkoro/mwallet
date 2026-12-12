"""Robustness test: publish malformed events to raw-stream.

The inference job must route them to the dlq-stream topic and to
/data/dlq/inference instead of crashing. Each case targets one validation rule
of streaming/inference.py.

Usage (from the project root, venv active):
  python scripts/test_dlq.py
  docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:9092 --topic dlq-stream --from-beginning --timeout-ms 10000
"""
import json
import os
import sys
import uuid

from kafka import KafkaProducer

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from config.settings import KAFKA_BOOTSTRAP_HOST, TOPIC_RAW  # noqa: E402

VALID = {
    "step": 1, "type": "TRANSFER", "amount": 1000.0,
    "nameOrig": "C_TEST_ORIG", "oldbalanceOrg": 1000.0, "newbalanceOrig": 0.0,
    "nameDest": "C_TEST_DEST", "oldbalanceDest": 0.0, "newbalanceDest": 0.0,
    "isFraud": 0, "isFlaggedFraud": 0,
}


def case(**overrides):
    event = dict(VALID, transaction_id=f"dlq-test-{uuid.uuid4()}")
    for key, value in overrides.items():
        if value is None:
            event.pop(key, None)
        else:
            event[key] = value
    return json.dumps(event).encode("utf-8")


CASES = {
    "malformed_json": b'{"transaction_id": "broken", "amount": ',
    "not_json": b"this is not json",
    "missing_transaction_id": case(transaction_id=None),
    "missing_amount": case(amount=None),
    "missing_type": case(type=None),
    "negative_amount": case(amount=-50.0),
}


def main():
    producer = KafkaProducer(bootstrap_servers=[KAFKA_BOOTSTRAP_HOST],
                             acks="all")
    for name, payload in CASES.items():
        producer.send(TOPIC_RAW, value=payload)
        print(f"sent {name}: {payload[:80]!r}")
    producer.flush()
    producer.close()
    print(f"{len(CASES)} malformed events sent to {TOPIC_RAW}; "
          "expected the same number in dlq-stream")


if __name__ == "__main__":
    main()
