#!/usr/bin/env python3
"""Measure local Kafka send to durable risk score latency."""
import json
import math
import os
import subprocess
import time
from datetime import datetime
from uuid import uuid4

from kafka import KafkaProducer

from bankstream.events import generate_transactions

COMPOSE = ["docker", "compose", "--profile", "m2", "--profile", "m4", "--profile", "risk-stream"]
READ = """
import json, sqlite3, sys
ids = json.load(sys.stdin)
with sqlite3.connect('file:/stream-state/risk.sqlite?mode=ro', uri=True) as db:
    query = 'SELECT transaction_id, scored_at FROM scores WHERE transaction_id IN (' + ','.join('?' for _ in ids) + ')'
    print(json.dumps(dict(db.execute(query, ids))))
"""


def sample(producer, rate, count=100):
    sent = {}
    futures = []
    start = time.monotonic()
    for i, event in enumerate(generate_transactions(count, 113, 13000, "history")):
        time.sleep(max(0, start + i / rate - time.monotonic()))
        event["transaction_id"] = str(uuid4())
        sent[event["transaction_id"]] = time.time()
        futures.append(producer.send("transactions", json.dumps(event).encode()))
    for future in futures:
        future.get(timeout=20)
    deadline = time.monotonic() + 25
    while True:
        scores = json.loads(subprocess.check_output(
            [*COMPOSE, "exec", "-T", "risk-stream", "python", "-c", READ],
            input=json.dumps(list(sent)), text=True, timeout=10,
        ))
        if len(scores) == count or time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    latencies = sorted(1000 * (datetime.fromisoformat(at).timestamp() - sent[key])
                       for key, at in scores.items())
    if latencies and latencies[0] < 0:
        raise RuntimeError("Worker and host clocks differ. Latency sample is invalid.")
    def percentile(fraction):
        return round(latencies[math.ceil(len(latencies) * fraction) - 1], 1) if latencies else None
    return {"target_events_per_second": rate, "published": count, "scored": len(scores),
            "unscored": count - len(scores), "p50_ms": percentile(.5), "p95_ms": percentile(.95)}


if __name__ == "__main__":
    os.environ.setdefault("DOCKER_CONTEXT", "orbstack")
    producer = KafkaProducer(bootstrap_servers="localhost:29092", acks="all")
    try:
        for rate in (10, 50, 100):
            print(json.dumps(sample(producer, rate)), flush=True)
    finally:
        producer.close()
