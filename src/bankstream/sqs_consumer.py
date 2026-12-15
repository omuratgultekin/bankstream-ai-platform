"""Small SQS consumer example: acknowledge valid transactions and let SQS redrive invalid ones."""

import argparse
import json
import os
import time

import boto3


def valid_transaction(body: str) -> bool:
    try:
        event = json.loads(body)
        return (
            isinstance(event, dict)
            and isinstance(event.get("transaction_id"), str)
            and bool(event["transaction_id"])
            and isinstance(event.get("amount"), (int, float))
            and event["amount"] >= 0
            and isinstance(event.get("event_time"), str)
        )
    except (json.JSONDecodeError, TypeError, ValueError):
        return False


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--queue-url", default=os.getenv("SQS_QUEUE_URL"), required=not bool(os.getenv("SQS_QUEUE_URL")))
    parser.add_argument("--dlq-url", default=os.getenv("SQS_DLQ_URL"))
    parser.add_argument("--endpoint-url", default=os.getenv("SQS_ENDPOINT_URL"))
    parser.add_argument("--max-seconds", type=int, default=60)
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
    processed = rejected = 0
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
                sqs.delete_message(
                    QueueUrl=args.queue_url,
                    ReceiptHandle=message["ReceiptHandle"],
                )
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

    print(f"SQS_CONSUMER_RESULT processed={processed} rejected={rejected}")


if __name__ == "__main__":
    main()
