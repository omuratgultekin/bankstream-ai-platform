import argparse, json, os, time
from typing import Iterable
import boto3
from botocore.exceptions import BotoCoreError, ClientError
from kafka import KafkaProducer
from .events import generate_transactions
from .kafka_auth import producer_auth_config


def publish_sqs_batch(sqs, queue_url: str, bodies: Iterable[str]) -> int:
    def send_batch(entries):
        pending = entries
        for attempt in range(5):
            try:
                response = sqs.send_message_batch(QueueUrl=queue_url, Entries=pending)
            except (BotoCoreError, ClientError) as error:
                if isinstance(error, ClientError) and error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 500) < 500:
                    raise
                if attempt == 4:
                    raise
            else:
                failures = response.get("Failed", [])
                if not failures:
                    return
                permanent = [failure for failure in failures if failure.get("SenderFault")]
                if permanent:
                    raise RuntimeError(f"SQS rejected entries: {permanent}")
                failed_ids = {failure["Id"] for failure in failures}
                pending = [entry for entry in pending if entry["Id"] in failed_ids]
                if attempt == 4:
                    raise RuntimeError(f"SQS retries exhausted: {failures}")
            time.sleep(min(2 ** attempt * 0.25, 4))

    sent = 0
    batch = []
    for index, body in enumerate(bodies):
        batch.append({"Id": str(index % 10), "MessageBody": body})
        if len(batch) == 10:
            send_batch(batch)
            sent += len(batch)
            batch = []
    if batch:
        send_batch(batch)
        sent += len(batch)
    return sent


def main():
    parser = argparse.ArgumentParser(description="Publish deterministic synthetic transactions")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-id", type=int, default=0)
    parser.add_argument("--profile", choices=["baseline", "behavioral", "history"], default="baseline")
    parser.add_argument("--malformed", type=int, default=0, help="Append this many intentionally invalid JSON records")
    parser.add_argument("--sqs-queue-url", default=os.getenv("SQS_QUEUE_URL"), help="Optional SQS queue for an additional copy of each event")
    parser.add_argument("--sqs-endpoint-url", default=os.getenv("SQS_ENDPOINT_URL"), help="Optional SQS endpoint, such as Floci's local API")
    args = parser.parse_args()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode(),
        acks="all",
        **producer_auth_config(),
    )
    topic = os.getenv("KAFKA_TOPIC", "transactions")
    sqs_client = None
    sqs_bodies = []
    if args.sqs_queue_url:
        sqs_kwargs = {
            "region_name": os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION", "us-east-1"),
        }
        if args.sqs_endpoint_url:
            sqs_kwargs["endpoint_url"] = args.sqs_endpoint_url
        if os.getenv("AWS_ACCESS_KEY_ID"):
            sqs_kwargs["aws_access_key_id"] = os.environ["AWS_ACCESS_KEY_ID"]
        if os.getenv("AWS_SECRET_ACCESS_KEY"):
            sqs_kwargs["aws_secret_access_key"] = os.environ["AWS_SECRET_ACCESS_KEY"]
        sqs_client = boto3.client("sqs", **sqs_kwargs)
    futures = []
    for event in generate_transactions(args.count, args.seed, args.start_id, args.profile):
        futures.append(producer.send(topic, event))
        if sqs_client:
            sqs_bodies.append(json.dumps(event, separators=(",", ":")))
    for _ in range(args.malformed):
        futures.append(producer.send(topic, b'{"transaction_id":'))
        if sqs_client:
            sqs_bodies.append('{"transaction_id":')
    producer.flush()
    for future in futures:
        future.get(timeout=30)
    producer.close()
    print(f"Published {args.count} valid and {args.malformed} malformed event(s) to {topic}")
    if sqs_client:
        sqs_sent = publish_sqs_batch(sqs_client, args.sqs_queue_url, sqs_bodies)
        print(f"Published {sqs_sent} matching event(s) to SQS queue {args.sqs_queue_url}")

if __name__ == "__main__": main()
