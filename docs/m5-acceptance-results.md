# M5 Local Kubernetes Acceptance Results

**Observed:** 2026-12-14 on macOS Apple Silicon with OrbStack.

## Environment

- Kubernetes context: `orbstack`
- Node: `orbstack`, Kubernetes `v1.36.5+orb1`, ARM64, `Ready`
- Helm: `v4.3.3`
- Storage class: `local-path`
- Helm release: `bankstream` in namespace `bankstream`
- Persistent claim: `bankstream-mlflow`, 5 GiB, `Bound`

## Deployed slice

Helm runs MLflow and the FastAPI model API in Kubernetes. The deployment script builds the existing ARM64 image and copies the existing Compose M4 SQLite tracking database, model artifacts, and manifest into the Kubernetes PVC. The scoring API loaded the same M4 run ID from that manifest. Kafka, Spark, Airflow, Trino, Superset, and lakehouse services remain on Docker Compose; Trino-backed dashboard queries were not part of this Kubernetes acceptance.

## Acceptance

Command: `./scripts/m5-acceptance.sh`

- Helm chart lint: passed (one informational recommendation: add a chart icon)
- Helm render: passed
- Kubernetes model API pod readiness: passed
- `/health`: passed; model run `0ea55e3ac98041ed8ba7f410c5671bbf`
- `/model-info`: passed; synthetic-label semantics present
- `/score`: passed; risk score `1.0000`, flagged `true` for the chosen synthetic sample
- Invalid negative amount: rejected with HTTP 422

The score is a synthetic demonstration only; it is not a verified fraud finding or a production banking decision. The PVC is preserved on Helm uninstall so the local model tracking data is not discarded accidentally.
