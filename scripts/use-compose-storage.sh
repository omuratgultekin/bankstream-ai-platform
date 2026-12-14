#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]] \
  && kubectl get deployment bankstream-spark-streaming --namespace bankstream >/dev/null 2>&1; then
  kubectl scale deployment bankstream-spark-streaming --namespace bankstream --replicas=0
fi
docker compose --profile jobs --profile m2 --profile m3 --profile m4 up -d --build --force-recreate airflow trino superset model-api spark
docker compose --profile m2 --profile m3 --profile m4 ps
echo "Compose services now use the original Compose PostgreSQL and MinIO endpoints."
