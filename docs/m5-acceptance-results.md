# M5 Local Kubernetes Acceptance Results

**Observed:** 2026-12-14 on macOS Apple Silicon with OrbStack.

## Environment

- Kubernetes context: `orbstack`
- Node: `orbstack`, Kubernetes `v1.36.5+orb1`, ARM64, `Ready`
- Helm: `v4.3.3`
- Storage class: `local-path`
- Helm release: `bankstream` in namespace `bankstream`
- Persistent claims: MLflow 5 GiB, PostgreSQL 1 GiB, MinIO 2 GiB, Kafka 2 GiB; all `Bound`

## Deployed slice

Helm runs single-node Kafka (KRaft), MLflow, the FastAPI model API, PostgreSQL, and MinIO in Kubernetes. PostgreSQL stores the Iceberg catalog and MinIO stores Bronze/Silver/Gold objects. `deploy-m5-storage.sh` copies the Compose catalog and objects into persistent Kubernetes volumes. Airflow, Trino, Superset, Spark compute, and the M4 model API remain on Compose and can use the Kubernetes PostgreSQL/MinIO endpoints; Compose Spark and event producers use the Kubernetes Kafka NodePort. The Compose Kafka/PostgreSQL/MinIO stay available as a fallback. `use-compose-storage.sh` reconnects Spark and analytics services to Compose Kafka/storage. This single-broker setup is for local portfolio use; it does not provide Kafka high availability.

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
- Kubernetes MinIO mirror: 1,688 Parquet objects at the final M5 acceptance run (includes the M2 batch and M5 stream acceptance objects)
- Airflow M2 DAG: passed against Kubernetes storage
- Trino reconciliation: 1,000 Silver rows, 1,000 unique IDs, 0 invalid amounts; 20 Gold groups and 1,000 Gold transactions
- Silver deduplication: identical replayed transaction IDs collapse to one row; conflicting payloads remain a hard quality-gate failure. Bronze retains the raw replay records.
- Superset: 1 Trino connection, 2 datasets, 8 charts, 1 dashboard; all 8 chart queries rendered
- `./scripts/m5-acceptance.sh`: passed for Helm lint/render, PostgreSQL, MinIO, model API health/info/scoring, and invalid-input rejection
- Kafka StatefulSet: 1/1 Ready with a 2 GiB persistent volume; the `transactions` topic is provisioned
- Host event generation targets M5 Kafka with `./scripts/produce-m5.sh --count 1000` (or `make producer-m5`).
- `./scripts/m5-kafka-acceptance.sh`: passed through Kubernetes Kafka → Compose Spark → Kubernetes MinIO; 1,000/1,000 unique valid events and 3 malformed events quarantined. The verifier polls until the full batch lands in object storage.

The Compose services use OrbStack's local Kubernetes node/service networks. This is a local integration for the OrbStack profile, not a portable cloud network configuration; AWS/Azure need environment-specific service endpoints and storage configuration.

The score is a synthetic demonstration only; it is not a verified fraud finding or a production banking decision. Stateful data PVCs are preserved on Helm uninstall so the local catalog, objects, and MLflow tracking data are not discarded accidentally.
