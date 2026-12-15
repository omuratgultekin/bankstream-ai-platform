# Floci S3 streaming acceptance results

**Result: PASS** · Run on 2026-12-15 against Floci 2.6.0, OrbStack Docker, Compose Kafka, and the BankStream Spark 3.5.5 image.

The acceptance script created an isolated Kafka topic and temporary S3 bucket, published 25 deterministic valid events plus 3 malformed records, and ran Spark Structured Streaming in `available-now` mode. Spark wrote Bronze Parquet and quarantine JSON through S3A to Floci. A separate Spark verifier then read both prefixes back from Floci.

```text
ACCEPTANCE_RESULT rows=25 unique=25 quarantined_records=3
PASS: Spark read Kafka events and wrote/read Bronze and quarantine through Floci S3
```

The temporary Kafka topic and S3 bucket were removed after the run. The initial region mismatch exposed an empty `bankstream` bucket created by the first test attempt; that empty test-created bucket was also removed. The passing acceptance uses a temporary `us-east-1` bucket, which matches the Hadoop S3A client's default region in this project. A bucket created in `eu-west-2` returned S3 `301 PermanentRedirect` even when the region override was set, so non-default bucket regions are not claimed as supported yet.

The test uses Floci only for the S3 API. Kafka remains the existing Compose Kafka broker. It does not validate Trino queries, Iceberg Silver/Gold batch writes, MSK emulation, or AWS deployment. The existing OrbStack Kubernetes M5 services remained running and were not modified.

Re-run with:

```bash
./scripts/floci-acceptance.sh
```
