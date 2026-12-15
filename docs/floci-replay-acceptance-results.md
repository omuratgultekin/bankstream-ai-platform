# Floci checkpoint recovery and appended-batch acceptance

**Result: PASS (2026-12-15, OrbStack).** Spark recovered from termination during an in-flight Kafka micro-batch using a checkpoint stored in Floci S3, then consumed a later appended batch from the same Kafka topic without duplicating the first batch.

## Run

```bash
./scripts/floci-replay-acceptance.sh
```

The acceptance uses a disposable topic on Compose Kafka and unique Floci S3 paths. It publishes 1,000 deterministic transactions and 3 malformed records, starts Spark in `available-now` mode, and injects a 120-second pause in the first non-empty `foreachBatch`. The script forcibly removes only that disposable Spark container while it is paused. A replacement Spark container restarts with the exact same Floci checkpoint. Then the producer appends 500 more transactions (with non-overlapping IDs) and 2 malformed records, and Spark runs again with the same checkpoint.

## Observed result

```text
Published 1000 valid and 3 malformed event(s)
PASS: Spark reached batch 0 pause; terminating only the disposable acceptance container.
PASS: Spark restarted with the same checkpoint and recovered the interrupted batch.
Published 500 valid and 2 malformed event(s)
PASS: Same checkpoint consumed a second appended batch without replaying the first offsets.
ACCEPTANCE_RESULT rows=1500 unique=1500 quarantined_records=5
PASS: Floci S3 checkpoint recovery + append acceptance (1,500 unique Bronze rows, 5 quarantined records).
```

The temporary topic, bucket and objects are removed when the script exits. The existing Floci installation, Compose Kafka data outside the unique topic, and M5 Kubernetes workloads are not modified.

## Limit of the test

The injected interruption is deliberately before the Bronze writer persists its first batch. It verifies restart from the same checkpoint, completion of the interrupted offsets, and later offset progression. It does not emulate a crash in the narrow window after an S3 write succeeds but before Spark commits the batch to its checkpoint; exactly-once output under that failure timing is not claimed. The streaming source in this replay test is Compose Kafka; Floci MSK source connectivity was separately verified in the [MSK acceptance](floci-msk-acceptance-results.md).
