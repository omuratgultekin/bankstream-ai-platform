# Synthetic profiles and message reliability

## Profiles

The default `baseline` profile preserves existing demo behavior. The optional `behavioral` profile generates overlapping amounts and probabilistic labels influenced by category, country, time and amount. It includes a risk shift after index 10,000. IDs and payloads are deterministic per seed and index. This is a teaching simulation, not a validated fraud dataset.

Use `PYTHONPATH=src .venv/bin/python -m bankstream.producer --profile behavioral --count 10000 --seed 73` to publish it. The local evaluation script in the [demo guide](portfolio-demo.md) uses chronological windows and chooses the threshold on validation data.

## SQS

The optional dual publisher first confirms Kafka sends, then sends SQS batches. It retries transient batch failures using only failed entries, with bounded backoff. An ambiguous network failure can still create duplicates.

For the example consumer, enable a persistent SQLite ledger with `--state-db .artifacts/sqs-consumer.sqlite` or `SQS_STATE_DB`. The demo records a transaction ID and canonical payload hash before acknowledging a message. Replays with the same payload are acknowledged without another record. Conflicting payloads and invalid messages remain unacknowledged for the queue's configured redrive policy.

The ledger is a local demo processing result. External side effects would need their own transactional idempotency design. Kafka and SQS publication is not atomic. A durable transactional outbox and reconciliation are required for a stronger delivery guarantee. Configure a DLQ and retention policy before relying on redrive.
