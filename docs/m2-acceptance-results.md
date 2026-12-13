# M2 Lakehouse and Orchestration Acceptance Results

**Run date:** 2026-12-13 (UTC)  
**Environment:** OrbStack, Linux `aarch64`, 10 CPUs, ~16 GiB Docker memory; 26 GiB free host disk before pulling M2 images.  
**Deployment:** Docker Compose `m2` profile on the local Mac.

## Services

| Service | Image/runtime | Observed result |
|---|---|---|
| Airflow | `apache/airflow:2.10.5-python3.12` with Java 17 and PySpark 3.5.5 | Running and healthy; DAG `bankstream_lakehouse_batch` loaded and scheduled daily |
| Trino | `trinodb/trino:484` | Running and healthy; Iceberg JDBC catalog loaded |
| PostgreSQL | Existing M1 PostgreSQL 16.6 | Healthy; backs the Iceberg JDBC catalog |
| MinIO | Existing M1 MinIO service | Healthy; stores Iceberg warehouse data |
| Kafka/Spark | Existing M1 stream | Running during the M2 acceptance |

## Acceptance checks

- `docker compose --profile jobs --profile m2 config -q`: **passed**.
- Airflow DAG import/list: **passed**; one scheduled run and the manually triggered acceptance run both reached `success` after the DAG was unpaused.
- Airflow task ran Spark 3.5.5 with Iceberg Spark runtime 1.8.1, Iceberg AWS bundle, PostgreSQL JDBC driver, and Hadoop AWS connector: dependencies resolved successfully from Maven Central.
- Silver quality gate: **1,000 Bronze rows**, **0 duplicate IDs**, **0 null IDs**, **0 invalid amounts**, **0 missing required dimensions**.
- Trino queried the Iceberg tables successfully: `silver_rows=1000`, `unique_ids=1000`, `invalid_amounts=0`, `gold_groups=20`, `gold_transactions=1000`, `suspicious=75`.
- Full `./scripts/m2-acceptance.sh` command: **passed** after fixing Airflow volume permissions and ensuring the DAG is unpaused.
- Existing generator unit tests: **2 passed**. Python compile checks, shell syntax checks, and Compose validation: **passed**.

## Notes and limitations

Silver and Gold are full-refresh Iceberg snapshots; repeated Airflow runs retained the same 1,000 Silver rows and Gold reconciled to 1,000 source transactions. The 75 suspicious flags are synthetic scenario labels, not verified fraud outcomes. Airflow is configured for the local single-container development setup, not production deployment. Airflow and Trino host ports bind to localhost. `./scripts/stop-m2.sh` stops only Airflow and Trino and keeps the shared M1 volumes.
