# Floci messaging and application-services acceptance

**Result: PASS (2026-12-15, OrbStack).** The optional BankStream producer published the same synthetic events to Compose Kafka and Floci SQS. A consumer acknowledged valid transactions and left malformed JSON for SQS redrive. EventBridge routed a matching risk-review event to SQS, and Secrets Manager stored/read/versioned an ephemeral synthetic configuration secret.

## Run

```bash
./scripts/floci-messaging-acceptance.sh
```

The acceptance creates uniquely named, disposable resources and removes them on exit:

1. Creates an SQS transaction queue and dead-letter queue with `maxReceiveCount=2`.
2. Sends three valid synthetic transactions and one malformed JSON record to both a temporary Compose Kafka topic and the SQS queue.
3. Runs `bankstream.sqs_consumer`: it validates and deletes the three valid messages, while leaving the malformed record unacknowledged for SQS native redrive.
4. Creates an EventBridge bus/rule that matches `TransactionRiskReview`, publishes one synthetic risk event, and verifies delivery to an SQS target queue.
5. Creates, reads, updates, reads again, and deletes a synthetic-only secret in Secrets Manager.

Observed output:

```text
Published 3 valid and 1 malformed event(s) to bankstream_floci_sqs_dd4bb18e3376
Published 4 matching event(s) to SQS queue http://localhost:4566/000000000000/bankstream-tx-dd4bb18e3376
SQS_CONSUMER_RESULT processed=3 rejected=2
PASS: SQS acknowledged 3 valid transactions and moved malformed input to native DLQ (visible=1).
PASS: EventBridge matched TransactionRiskReview and delivered it to SQS.
PASS: Secrets Manager created, read, and versioned an ephemeral synthetic config secret.
```

## Integration boundary

SQS publishing is optional on `bankstream.producer`; omit `--sqs-queue-url` to keep the existing Kafka-only behavior. The local consumer demonstrates validation, acknowledgement, and native redrive. EventBridge routing and Secrets Manager lifecycle are acceptance examples, not yet runtime dependencies of the BankStream dashboards or fraud API. The secret contains synthetic test configuration only. This is Floci API compatibility evidence; it does not validate AWS IAM policies, delivery timing, scale, billing, or production retry guarantees. See [Floci SQS docs](https://floci.io/floci/services/sqs/), [EventBridge docs](https://floci.io/floci/services/eventbridge/), and [Secrets Manager coverage](https://floci.io/floci/services/).
