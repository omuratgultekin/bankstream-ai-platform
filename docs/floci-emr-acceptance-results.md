# Floci EMR Serverless Spark runner acceptance

**Result: PASS (2026-12-15, OrbStack).** Floci's opt-in Docker runner launched the AWS EMR Serverless 7.10.0 ARM64 Spark runtime image and executed two actual Spark jobs. The second job ran BankStream's `lakehouse.transform.run_batch` code against Floci S3 and Glue Data Catalog.

## Run

```bash
./scripts/floci-emr-acceptance.sh
```

The script starts a disposable Floci instance with `FLOCI_SERVICES_EMRSERVERLESS_RUNNER_MODE=docker`, stages 25 synthetic transactions and the project code in a temporary Floci S3 bucket, creates a temporary EMR Serverless application, and submits two jobs:

1. A Spark seed job in the EMR 7.10 runtime reads JSON from Floci S3 and writes Bronze Parquet.
2. The project's `lakehouse.transform.run_batch` reads Bronze, applies the actual Silver quality checks, and writes Silver and Gold Iceberg tables to Floci S3 using the Floci Glue endpoint.

Observed output:

```text
EMR job 744e1c80662c410f completed successfully.
M2_QUALITY_RESULT {'bronze_rows': 25, 'duplicate_ids': 0, 'null_ids': 0, 'invalid_amounts': 0, 'missing_dimensions': 0, 'bronze_duplicate_rows': 0, 'silver_rows': 25, 'gold_rows': 16, 'silver_table': 'iceberg.silver.transactions', 'gold_table': 'iceberg.gold.daily_transaction_summary'}
PASS: Floci EMR Serverless Docker runner executed BankStream Spark Bronze -> Iceberg Silver/Gold on its real EMR runtime image.
```

The runner downloaded `public.ecr.aws/emr-serverless/spark/emr-7.10.0:latest` (manifest digest `sha256:cbbd554ff74f5750906f1736f95f5b9ab2c86ec1299f4c2a430cd1ae678195d1`). A first attempt hit Floci's documented five-minute image-pull timeout; the script now raises that limit to 30 minutes, and the image is cached for subsequent local runs.

## Fix made during acceptance

The first BankStream EMR transform failed because AWS-mode S3A defaults to virtual-hosted style and HTTPS. Against Floci, Hadoop then tried to resolve a hostname in the form `<bucket>.<floci-host>`. `lakehouse.s3_config.s3a_options()` now accepts an explicit `S3_ENDPOINT` in AWS mode; that local opt-in enables path-style addressing and selects TLS from the endpoint scheme, while ordinary AWS mode still has no endpoint and keeps AWS defaults. The AWS preflight assertions cover both settings.

The script removes its temporary application, jobs, S3 bucket, Glue catalog state, Floci container, job containers, and Floci EMR history volumes. Existing Compose and M5 services stayed running.

## Limits

This proves the BankStream batch code can execute in Floci's local EMR 7.10.0 runner against Floci S3 and Glue. Floci runs Spark in a local-mode Docker container by default; this does not test AWS-managed serverless capacity, IAM permissions, billing, autoscaling, AWS networking, or an AWS deployment. It is an emulator integration result, not cloud acceptance evidence.
