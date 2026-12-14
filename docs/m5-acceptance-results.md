# M5 Local Kubernetes Acceptance Results

**Observed:** 2026-12-14 on macOS Apple Silicon with OrbStack.

## Environment

- Kubernetes context: `orbstack`
- Node: `orbstack`, Kubernetes `v1.36.5+orb1`, ARM64, `Ready`
- Helm: `v4.3.3`
- Storage class: `local-path`
- Helm release: `bankstream` in namespace `bankstream`
- Helm profile: shared generic defaults plus `values-orbstack.yaml`; the deployment script injects the node IPv4 address for Kafka's advertised listener
- Persistent claims: MLflow 5 GiB, PostgreSQL 1 GiB, MinIO 2 GiB, Kafka 2 GiB; all `Bound`

## Deployed slice

Helm runs single-node Kafka (KRaft), the Spark streaming workload, MLflow, the FastAPI model API, PostgreSQL, and MinIO in Kubernetes. The streaming workload runs Spark local mode (`local[2]`) in one Kubernetes pod with a readiness-checked UI; it is a local single-pod deployment, not a multi-executor Spark cluster. PostgreSQL stores the Iceberg catalog and MinIO stores Bronze/Silver/Gold objects. `deploy-m5-storage.sh` copies the Compose catalog and objects into persistent Kubernetes volumes. Airflow, Trino, Superset, and the M4 model API remain on Compose and connect to Kubernetes PostgreSQL/MinIO. Compose Kafka/PostgreSQL/MinIO remain available as a fallback. `use-compose-storage.sh` scales down Kubernetes Spark and reconnects streaming and analytics clients to Compose services. The single-broker setup is for local portfolio use and has no Kafka high availability.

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
- Kubernetes MinIO: 2,287 Parquet objects at the latest M5 acceptance run (includes the M2 batch and isolated Spark acceptance objects)
- Airflow M2 DAG: passed against Kubernetes storage
- Trino reconciliation: 1,000 Silver rows, 1,000 unique IDs, 0 invalid amounts; 20 Gold groups and 1,000 Gold transactions
- Silver deduplication: identical replayed transaction IDs collapse to one row; conflicting payloads remain a hard quality-gate failure. Bronze retains the raw replay records.
- Superset: 1 Trino connection, 2 datasets, 8 charts, 1 dashboard; all 8 chart queries rendered
- `./scripts/m5-acceptance.sh`: passed for Helm lint/render, PostgreSQL, MinIO, model API health/info/scoring, and invalid-input rejection
- Kafka StatefulSet: 1/1 Ready with a 2 GiB persistent volume; the `transactions` topic is provisioned
- Host event generation targets M5 Kafka with `./scripts/produce-m5.sh --count 1000` (or `make producer-m5`).
- Kubernetes Spark streaming deployment: 1/1 Ready, using the locally built non-root ARM64 Spark image with Kafka/S3A connector dependencies cached in the image.
- `./scripts/m5-kafka-acceptance.sh`: passed through Kubernetes Kafka → Kubernetes Spark → Kubernetes MinIO; 1,000/1,000 unique valid events and exactly 3 malformed events quarantined. The test uses an isolated topic, checkpoint, and object prefix.
- Fresh-pod checkpoint resume (2026-12-14): passed. The acceptance workflow completed once, then started a new Spark pod against the same Kafka topic and MinIO checkpoint; the final result remained `rows=1000 unique=1000 quarantined_records=3`. This verifies checkpoint reuse across pod recreation after a completed run; it does not simulate killing Spark during an active batch.
- Mid-batch pod-loss recovery (2026-12-14): `./scripts/m5-spark-crash-acceptance.sh` passed. An isolated Spark job paused inside its first non-empty batch, the test forcibly deleted that Kubernetes Job/pod, then a fresh recovery pod reused the same Kafka topic and MinIO checkpoint. Final MinIO readback was `rows=1000 unique=1000 quarantined_records=3`, with no lost or duplicated records. The continuously running Spark Deployment was not interrupted.
- Portability configuration check (2026-12-14): generic Helm rendering omitted OrbStack-pinned ClusterIPs; the OrbStack values profile rendered with its expected NodePort and injected IPv4 host; a Kafka LoadBalancer example rendered an external DNS address without a fixed NodePort. These are template checks, not a cloud deployment.
- `./scripts/start-m5-integrated.sh`: passed end to end after profile separation. The final Compose Airflow/Trino container environments point at the OrbStack PostgreSQL and MinIO service addresses; Kafka and Spark were 1/1 Ready. The M2/M3 acceptance run passed with 1,000 Silver/Gold transactions and all 8 dashboard chart queries.

OrbStack network pins are isolated in `infrastructure/kubernetes/bankstream/values-orbstack.yaml`; deployment scripts resolve the current node and service addresses at runtime. The shared Helm values permit dynamic ClusterIPs and configurable external Kafka service types. This is portability groundwork, not a tested cloud deployment: AWS/Azure still need provider-specific service endpoints, object-storage/identity integration, registry images, storage classes, and acceptance runs.

The score is a synthetic demonstration only; it is not a verified fraud finding or a production banking decision. Stateful data PVCs are preserved on Helm uninstall so the local catalog, objects, and MLflow tracking data are not discarded accidentally.
