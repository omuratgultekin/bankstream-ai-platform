# Floci checkpoint recovery and appended-batch acceptance

**Result: PASS (2026-12-15, OrbStack).** Spark recovered from termination after the Bronze Parquet write completed but before `foreachBatch` returned and the Kafka source checkpoint could commit. It replayed the batch using the same Floci S3 checkpoint, then consumed a later appended batch without duplicate transaction IDs.

## Run

```bash
./scripts/floci-replay-acceptance.sh
```

The acceptance uses a disposable topic on Compose Kafka and unique Floci S3 paths. It publishes 1,000 deterministic transactions and 3 malformed records, starts Spark in `available-now` mode, writes Bronze batch 0 with the production `overwrite` behavior, then injects a 120-second pause before the callback returns. The script forcibly removes only that disposable Spark container during this pause. A replacement Spark container restarts with the exact same Floci checkpoint, causing Kafka offsets for batch 0 to be replayed and the same deterministic Bronze batch path to be overwritten. Then the producer appends 500 more transactions (with non-overlapping IDs) and 2 malformed records, and Spark runs again with the same checkpoint.

## Observed result

```text
Published 1000 valid and 3 malformed event(s)
PASS: Spark wrote Bronze batch 0 but has not returned from foreachBatch; terminating only the disposable acceptance container.
PASS: Spark restarted with the same checkpoint and replayed the post-write interrupted batch.
Published 500 valid and 2 malformed event(s)
PASS: Same checkpoint consumed a second appended batch without replaying the first offsets.
ACCEPTANCE_RESULT rows=1500 unique=1500 quarantined_records=5
PASS: Floci S3 checkpoint recovery + append acceptance (1,500 unique Bronze rows, 5 quarantined records).
```

The temporary topic, bucket and objects are removed when the script exits. The existing Floci installation, Compose Kafka data outside the unique topic, and M5 Kubernetes workloads are not modified.

## Limit of the test

This tests the important crash window after the S3 Bronze write succeeds but before Spark commits the source offsets to the checkpoint. It verifies idempotent replay for the current sink design, which overwrites a deterministic `batch_id` path. It does not prove generic exactly-once behavior for append-only or non-idempotent sinks. The streaming source in this replay test is Compose Kafka; Floci MSK source connectivity was separately verified in the [MSK acceptance](floci-msk-acceptance-results.md).
