# Clean install rehearsal

A fresh repository copy ran on OrbStack with a separate Compose project, isolated volumes and alternate host ports. The existing BankStream deployment was left in place. No AWS resources were deployed.

## Observed results

| Check | Result |
|---|---|
| Kafka | Published 1,000 synthetic transactions |
| Spark and MinIO | Bronze Parquet appeared and the Airflow sensor released |
| Airflow | First scheduled DAG and both tasks succeeded |
| Iceberg and Trino | Silver contained 1,000 rows and 1,000 distinct IDs. Gold contained 20 groups, 1,000 transactions and 75 synthetic flags |
| Superset | Fresh bootstrap succeeded. The dashboard displayed 1k transactions and 75 synthetic flags |
| MLflow and FastAPI | Initial model trained and authenticated API acceptance passed |
| Local scoring | Mean 22.81 ms, p95 41.83 ms across 20 requests |
| Python | 6 core tests and 15 ML tests passed |
| Floci | Local demo uploaded and read back 25 synthetic transactions unchanged |

The scoring timing is one local observation under concurrent load. Synthetic flags and model scores do not establish real-world fraud performance.

## Startup fixes

The first rehearsal exposed a Superset bootstrap race. It tried to inspect Iceberg before the first batch created the tables. The bootstrap now registers the known dataset columns, allowing the dashboard to start before data arrives.

The scheduled batch now waits for a Bronze batch containing both `_SUCCESS` and Parquet data. Only one DAG run can be active at a time. The clean rehearsal observed the sensor waiting before publishing and succeeding after data arrived. The final completion-marker check also passed against the isolated MinIO bucket.

Spark also needs the Kafka topic before it starts. The Compose configuration now creates it through an `init-kafka` job. The successful clean rehearsal created the topic explicitly; the new initializer was separately run successfully against that broker. The Airflow webserver worker count was reduced to one after its initial webserver startup timed out under load. Airflow reached healthy status after recreation with one worker. These final settings were checked separately after the full rehearsal.

The API acceptance script reads the bearer token from the environment or local `.env`. Keep that file private. `BANKSTREAM_API_URL` and `BANKSTREAM_MLFLOW_URL` can point to alternate local endpoints.

The baseline's perfect holdout metrics reflect the simple synthetic label rules. See [model comparison](model-improvement.md) for more difficult profiles.
