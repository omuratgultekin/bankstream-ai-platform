# Floci lakehouse and Trino acceptance results

**Result: PASS** · Run on 2026-12-15 using Floci S3, Compose Kafka, Spark 3.5.5, the Iceberg 1.8.1 JDBC catalog, Kubernetes PostgreSQL, and a temporary Trino 484 coordinator.

The end-to-end check used an isolated Kafka topic, a temporary Floci `us-east-1` bucket, and a unique Iceberg namespace. The M1 Spark stream wrote 25 valid events to Bronze and quarantined 3 malformed records. The M2 Spark batch ran through the real `bankstream_lakehouse_batch` Airflow DAG using `airflow dags test`, read Bronze, applied its quality gates, and wrote Silver and Gold Iceberg tables to Floci. Trino then queried the same JDBC catalog and read the Floci-backed table files.

```text
ACCEPTANCE_RESULT rows=25 unique=25 quarantined_records=3
M2_QUALITY_RESULT ... silver_rows=25, gold_rows=15, duplicate_ids=0, invalid_amounts=0
M2_BATCH_RESULT ... silver_rows=25, gold_rows=15
FLOCI_TRINO_RESULT silver_rows=25 unique_ids=25 invalid_amounts=0 gold_groups=15 gold_transactions=25
PASS: Trino queried both Floci-backed Iceberg tables and reconciled Gold to Silver
```

The Gold aggregation reconciled to all 25 Silver records across 15 groups. The test used separate table names in a temporary namespace, leaving the normal `silver.transactions` and `gold.daily_transaction_summary` tables unchanged. The temporary Trino container, Kafka topic, Iceberg catalog metadata, and Floci bucket were cleaned up. The project’s existing Trino service and M5 Kubernetes workloads were left running.

The temporary Trino coordinator used the PostgreSQL catalog host configured in the running Airflow service. In M5 hybrid mode this is the OrbStack Kubernetes PostgreSQL service, not the Compose PostgreSQL container. This preserves the same catalog visibility as the project’s existing analytics path.

This verifies a small local batch and query path, not production performance, AWS deployment, Floci MSK, or non-`us-east-1` bucket behavior. A Floci bucket in `eu-west-2` previously returned S3 `301 PermanentRedirect` with the current Hadoop/S3A setup.

Run again with:

```bash
./scripts/floci-lakehouse-acceptance.sh
```
