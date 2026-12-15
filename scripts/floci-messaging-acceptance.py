#!/usr/bin/env python3
"""Exercise SQS/DLQ, EventBridge-to-SQS, and Secrets Manager on local Floci."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import uuid

import boto3


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ENDPOINT = os.getenv("FLOCI_ENDPOINT", "http://127.0.0.1:4566")
REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
RUN_ID = re.sub(r"[^a-zA-Z0-9-]", "-", os.getenv("BANKSTREAM_FLOCI_RUN_ID", uuid.uuid4().hex[:12]))
TOPIC = f"bankstream_floci_sqs_{RUN_ID.replace('-', '_')}"
QUEUE = f"bankstream-tx-{RUN_ID}"
DLQ = f"bankstream-tx-dlq-{RUN_ID}"
EVENT_QUEUE = f"bankstream-events-{RUN_ID}"
BUS = f"bankstream-events-{RUN_ID}"
RULE = f"transaction-risk-{RUN_ID}"
SECRET = f"bankstream/floci/{RUN_ID}"

CLIENT_ARGS = {
    "endpoint_url": ENDPOINT,
    "region_name": REGION,
    "aws_access_key_id": os.getenv("AWS_ACCESS_KEY_ID", "floci"),
    "aws_secret_access_key": os.getenv("AWS_SECRET_ACCESS_KEY", "floci"),
}
sqs = boto3.client("sqs", **CLIENT_ARGS)
events = boto3.client("events", **CLIENT_ARGS)
secrets = boto3.client("secretsmanager", **CLIENT_ARGS)


def run(command: list[str], *, env: dict[str, str] | None = None) -> str:
    result = subprocess.run(command, cwd=ROOT, env=env, check=True, text=True, capture_output=True)
    return result.stdout


queue_url = dlq_url = event_queue_url = None
bus_created = rule_created = secret_created = topic_created = False

try:
    kafka_bootstrap = os.getenv("BANKSTREAM_FLOCI_KAFKA_HOST_BOOTSTRAP", "localhost:29092")
    kafka_internal = os.getenv("BANKSTREAM_FLOCI_KAFKA_INTERNAL", "kafka:9092")
    docker_env = os.environ | {"DOCKER_CONTEXT": os.getenv("DOCKER_CONTEXT", "orbstack")}
    for _ in range(40):
        try:
            run(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", kafka_internal, "--list"], env=docker_env)
            break
        except subprocess.CalledProcessError:
            time.sleep(2)
    run(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", kafka_internal, "--create", "--if-not-exists", "--topic", TOPIC, "--partitions", "1", "--replication-factor", "1"], env=docker_env)
    topic_created = True

    dlq_url = sqs.create_queue(QueueName=DLQ)["QueueUrl"]
    queue_url = sqs.create_queue(
        QueueName=QUEUE,
        Attributes={"VisibilityTimeout": "1", "ReceiveMessageWaitTimeSeconds": "1"},
    )["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    sqs.set_queue_attributes(
        QueueUrl=queue_url,
        Attributes={"RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "2"})},
    )

    producer_env = os.environ | {
        "PYTHONPATH": "src",
        "KAFKA_BOOTSTRAP_SERVERS": kafka_bootstrap,
        "KAFKA_TOPIC": TOPIC,
        "SQS_ENDPOINT_URL": ENDPOINT,
        "SQS_QUEUE_URL": queue_url,
        "AWS_ACCESS_KEY_ID": "floci",
        "AWS_SECRET_ACCESS_KEY": "floci",
        "AWS_DEFAULT_REGION": REGION,
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    producer_out = run([".venv/bin/python", "-m", "bankstream.producer", "--count", "3", "--seed", "8471", "--malformed", "1"], env=producer_env)
    print(producer_out.strip())

    consumer_env = producer_env | {"SQS_QUEUE_URL": queue_url, "SQS_ENDPOINT_URL": ENDPOINT}
    consumer_out = run(
        [".venv/bin/python", "-m", "bankstream.sqs_consumer", "--queue-url", queue_url, "--dlq-url", dlq_url, "--max-seconds", "25"],
        env=consumer_env,
    )
    print(consumer_out.strip())
    consumer_result = re.search(r"processed=(\d+) rejected=(\d+)", consumer_out)
    assert consumer_result and int(consumer_result[1]) == 3 and int(consumer_result[2]) >= 1, consumer_out
    dlq_count = int(sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"])
    assert dlq_count >= 1, f"expected poison message in DLQ, found {dlq_count}"
    print(f"PASS: SQS acknowledged 3 valid transactions and moved malformed input to native DLQ (visible={dlq_count}).")

    event_queue_url = sqs.create_queue(QueueName=EVENT_QUEUE)["QueueUrl"]
    event_queue_arn = sqs.get_queue_attributes(QueueUrl=event_queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    events.create_event_bus(Name=BUS)
    bus_created = True
    events.put_rule(
        Name=RULE,
        EventBusName=BUS,
        EventPattern=json.dumps({"source": ["bankstream.synthetic"], "detail-type": ["TransactionRiskReview"]}),
        State="ENABLED",
    )
    rule_created = True
    events.put_targets(EventBusName=BUS, Rule=RULE, Targets=[{"Id": "event-target", "Arn": event_queue_arn}])
    detail = {"transaction_id": f"evt-{RUN_ID}", "risk_score": 0.91, "decision": "review"}
    response = events.put_events(Entries=[{
        "Source": "bankstream.synthetic",
        "DetailType": "TransactionRiskReview",
        "Detail": json.dumps(detail),
        "EventBusName": BUS,
    }])
    assert response.get("FailedEntryCount", 1) == 0, response
    delivered = None
    for _ in range(15):
        messages = sqs.receive_message(QueueUrl=event_queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=1).get("Messages", [])
        for message in messages:
            body = json.loads(message["Body"])
            if body.get("detail-type") == "TransactionRiskReview" and body.get("source") == "bankstream.synthetic":
                delivered = body
                break
        if delivered:
            break
        time.sleep(1)
    assert delivered and delivered["detail"]["transaction_id"] == detail["transaction_id"], delivered
    print("PASS: EventBridge matched TransactionRiskReview and delivered it to SQS.")

    secret_value = json.dumps({"purpose": "synthetic-acceptance", "test_id": RUN_ID})
    secrets.create_secret(Name=SECRET, SecretString=secret_value)
    secret_created = True
    assert secrets.get_secret_value(SecretId=SECRET)["SecretString"] == secret_value
    updated_secret = json.dumps({"purpose": "synthetic-acceptance-updated", "test_id": RUN_ID})
    secrets.put_secret_value(SecretId=SECRET, SecretString=updated_secret)
    assert secrets.get_secret_value(SecretId=SECRET)["SecretString"] == updated_secret
    print("PASS: Secrets Manager created, read, and versioned an ephemeral synthetic config secret.")
finally:
    if rule_created:
        try:
            events.remove_targets(EventBusName=BUS, Rule=RULE, Ids=["event-target"])
            events.delete_rule(EventBusName=BUS, Name=RULE)
        except Exception as exc:  # cleanup must not hide the original acceptance failure
            print(f"WARN: EventBridge cleanup failed: {exc}", file=sys.stderr)
    if bus_created:
        try:
            events.delete_event_bus(Name=BUS)
        except Exception as exc:
            print(f"WARN: EventBridge bus cleanup failed: {exc}", file=sys.stderr)
    for url in (queue_url, dlq_url, event_queue_url):
        if url:
            try:
                sqs.delete_queue(QueueUrl=url)
            except Exception as exc:
                print(f"WARN: SQS queue cleanup failed: {exc}", file=sys.stderr)
    if secret_created:
        try:
            secrets.delete_secret(SecretId=SECRET, ForceDeleteWithoutRecovery=True)
        except Exception as exc:
            print(f"WARN: Secrets Manager cleanup failed: {exc}", file=sys.stderr)
    if topic_created:
        try:
            docker_env = os.environ | {"DOCKER_CONTEXT": os.getenv("DOCKER_CONTEXT", "orbstack")}
            run(["docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092", "--delete", "--topic", TOPIC], env=docker_env)
        except Exception as exc:
            print(f"WARN: Kafka topic cleanup failed: {exc}", file=sys.stderr)
