#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Select the OrbStack kubectl context first" >&2
  exit 1
}
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=postgres --timeout=180s
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=minio --timeout=180s
postgres_ip="$(kubectl get service bankstream-postgres --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
[[ -n "$postgres_ip" && -n "$minio_ip" ]] || { echo "M5 PostgreSQL/MinIO services are missing; run ./scripts/deploy-m5-storage.sh" >&2; exit 1; }

./scripts/start-m4.sh
echo "Reconnecting Compose analytics/orchestration to Kubernetes PostgreSQL ($postgres_ip) and MinIO ($minio_ip)..."
BANKSTREAM_POSTGRES_HOST="$postgres_ip" \
BANKSTREAM_S3_ENDPOINT="http://$minio_ip:9000" \
  docker compose --profile m2 --profile m3 --profile m4 up -d --build --force-recreate airflow trino superset model-api
docker compose --profile m2 --profile m3 --profile m4 ps
echo "Compose Spark/Airflow/Trino now use the M5 Kubernetes storage services."
