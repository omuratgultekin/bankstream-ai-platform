# M5 Local Kubernetes Acceptance Results

**Observed:** 2026-12-14 on macOS Apple Silicon with OrbStack.

## Environment

- Kubernetes context: `orbstack`
- Node: `orbstack`, Kubernetes `v1.36.5+orb1`, ARM64, `Ready`
- Helm: `v4.3.3`
- Storage class: `local-path`
- Helm release: `bankstream` in namespace `bankstream`
- Persistent claims: MLflow 5 GiB, PostgreSQL 1 GiB, MinIO 2 GiB; all `Bound`

## Deployed slice

Helm runs MLflow, the FastAPI model API, PostgreSQL, and MinIO in Kubernetes. PostgreSQL stores the Iceberg catalog and MinIO stores Bronze/Silver/Gold objects. `deploy-m5-storage.sh` copies the Compose catalog and objects into persistent Kubernetes volumes. Airflow, Trino, Superset, Spark, and the M4 model API remain on Compose and can be switched to the Kubernetes storage endpoints with `start-m5-integrated.sh`; Kafka and Spark compute remain on Compose. The Compose PostgreSQL and MinIO stay available as a fallback. `use-compose-storage.sh` reconnects the Compose services to that fallback.

## Acceptance

Command: `./scripts/m5-acceptance.sh`

- Helm chart lint: passed (one informational recommendation: add a chart icon)
- Helm render: passed
- Kubernetes model API pod readiness: passed
- `/health`: passed; model run `0ea55e3ac98041ed8ba7f410c5671bbf`
- `/model-info`: passed; synthetic-label semantics present
- `/score`: passed; risk score `1.0000`, flagged `true` for the chosen synthetic sample
- Invalid negative amount: rejected with HTTP 422

### Storage and dashboard integration (2026-12-14)

- Kubernetes PostgreSQL catalog: 2 Iceberg tables
- Kubernetes MinIO mirror: 492 Parquet objects after the M2 acceptance batch
- Airflow M2 DAG: passed against Kubernetes storage
- Trino reconciliation: 1,000 Silver rows, 1,000 unique IDs, 0 invalid amounts; 20 Gold groups and 1,000 Gold transactions
- Superset: 1 Trino connection, 2 datasets, 8 charts, 1 dashboard; all 8 chart queries rendered
- `./scripts/m5-acceptance.sh`: passed for Helm lint/render, PostgreSQL, MinIO, model API health/info/scoring, and invalid-input rejection

The Compose services use OrbStack's local Kubernetes service subnet. This is a local integration for the OrbStack profile, not a portable cloud network configuration; AWS/Azure need environment-specific service endpoints and storage configuration.

The score is a synthetic demonstration only; it is not a verified fraud finding or a production banking decision. Stateful data PVCs are preserved on Helm uninstall so the local catalog, objects, and MLflow tracking data are not discarded accidentally.
