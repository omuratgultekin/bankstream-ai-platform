"""Small SQS consumer example: acknowledge valid transactions and let SQS redrive invalid ones."""

import argparse
import hashlib
import json
import math
import os
import sqlite3
import time
from pathlib import Path

import boto3


def valid_transaction(body: str) -> bool:
    try:
        event = json.loads(body)
        return (
            isinstance(event, dict)
            and isinstance(event.get("transaction_id"), str)
            and bool(event["transaction_id"])
            and type(event.get("amount")) in (int, float)
            and math.isfinite(event["amount"])
            and event["amount"] >= 0
            and isinstance(event.get("event_time"), str)
        )
    except (json.JSONDecodeError, TypeError, ValueError):
        return False


def record_transaction(database: sqlite3.Connection, body: str) -> str:
    """Persist the demo processing result atomically before acknowledging SQS."""
    event = json.loads(body)
    canonical = json.dumps(event, sort_keys=True, separators=(",", ":"), allow_nan=False)
    digest = hashlib.sha256(canonical.encode()).hexdigest()
    with database:
        cursor = database.execute(
            "INSERT OR IGNORE INTO processed (transaction_id, payload_hash) VALUES (?, ?)",
            (event["transaction_id"], digest),
        )
        if cursor.rowcount:
            return "processed"
        stored = database.execute(
            "SELECT payload_hash FROM processed WHERE transaction_id = ?",
            (event["transaction_id"],),
        ).fetchone()[0]
        return "duplicate" if stored == digest else "conflict"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue-url", default=os.getenv("SQS_QUEUE_URL"), required=not bool(os.getenv("SQS_QUEUE_URL")))
    parser.add_argument("--dlq-url", default=os.getenv("SQS_DLQ_URL"))
    parser.add_argument("--endpoint-url", default=os.getenv("SQS_ENDPOINT_URL"))
    parser.add_argument("--max-seconds", type=int, default=60)
    parser.add_argument("--state-db", default=os.getenv("SQS_STATE_DB"),
                        help="Optional persistent SQLite file for demo deduplication")
    args = parser.parse_args()

    client_kwargs = {
        "region_name": os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
    }
    if args.endpoint_url:
        client_kwargs["endpoint_url"] = args.endpoint_url
    if os.getenv("AWS_ACCESS_KEY_ID"):
        client_kwargs["aws_access_key_id"] = os.environ["AWS_ACCESS_KEY_ID"]
    if os.getenv("AWS_SECRET_ACCESS_KEY"):
        client_kwargs["aws_secret_access_key"] = os.environ["AWS_SECRET_ACCESS_KEY"]
    sqs = boto3.client("sqs", **client_kwargs)
    database = None
    if args.state_db:
        Path(args.state_db).parent.mkdir(parents=True, exist_ok=True)
        database = sqlite3.connect(args.state_db, timeout=30)
        database.execute("CREATE TABLE IF NOT EXISTS processed "
                         "(transaction_id TEXT PRIMARY KEY, payload_hash TEXT NOT NULL)")
        database.commit()
    processed = rejected = duplicates = 0
    deadline = time.monotonic() + args.max_seconds

    while time.monotonic() < deadline:
        response = sqs.receive_message(
            QueueUrl=args.queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=1,
            VisibilityTimeout=1,
            AttributeNames=["ApproximateReceiveCount"],
        )
        messages = response.get("Messages", [])
        for message in messages:
            if valid_transaction(message["Body"]):
                outcome = record_transaction(database, message["Body"]) if database else "processed"
                if outcome == "conflict":
                    rejected += 1
                    continue
                sqs.delete_message(
                    QueueUrl=args.queue_url,
                    ReceiptHandle=message["ReceiptHandle"],
                )
                if outcome == "duplicate":
                    duplicates += 1
                else:
                    processed += 1
            else:
                # Leave poison messages unacknowledged. SQS applies RedrivePolicy.
                rejected += 1
        if args.dlq_url:
            attrs = sqs.get_queue_attributes(
                QueueUrl=args.dlq_url,
                AttributeNames=["ApproximateNumberOfMessages"],
            )["Attributes"]
            if int(attrs.get("ApproximateNumberOfMessages", "0")) > 0:
                break

    if database:
        database.close()
    print(f"SQS_CONSUMER_RESULT processed={processed} rejected={rejected} duplicates={duplicates}")


if __name__ == "__main__":
    main()
