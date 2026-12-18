"""Consume Kafka transactions and persist model scores before committing offsets."""
import json
import os
import signal
import time
from pathlib import Path

import mlflow
import mlflow.sklearn
from kafka import KafkaConsumer

from bankstream_ml.stream_store import heartbeat, open_store, process_batch

running = True


def stop(*_):
    global running
    running = False


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    manifest = json.loads(Path(os.getenv("M4_MODEL_MANIFEST", "/mlflow/active/manifest.json")).read_text())
    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
    model = mlflow.sklearn.load_model(manifest["model_uri"])
    db = open_store(os.getenv("BANKSTREAM_STREAM_DB", "/stream-state/risk.sqlite"))
    consumer = KafkaConsumer(
        os.getenv("KAFKA_TOPIC", "transactions"),
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        group_id=os.getenv("BANKSTREAM_RISK_GROUP", "bankstream-risk-v1"),
        auto_offset_reset=os.getenv("BANKSTREAM_RISK_OFFSET_RESET", "earliest"),
        enable_auto_commit=False,
        max_poll_records=200,
        max_poll_interval_ms=300000,
    )
    try:
        while running:
            batches = consumer.poll(timeout_ms=1000, max_records=200)
            records = [
                (f"{message.topic}:{message.partition}:{message.offset}", message.value)
                for messages in batches.values() for message in messages
            ]
            if records:
                scored, rejected = process_batch(db, records, model, manifest)
                consumer.commit()
                print(f"STREAM_BATCH scored={scored} rejected={rejected}", flush=True)
            heartbeat(db, manifest["run_id"])
    finally:
        consumer.close()
        db.close()


if __name__ == "__main__":
    main()
