#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
if ! docker info >/dev/null 2>&1; then
  echo "Docker is not reachable through context '$DOCKER_CONTEXT'. Open OrbStack and wait for its engine."
  exit 1
fi
docker compose --profile jobs --profile m2 --profile m3 --profile m4 ps -a
if [[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]]; then
  echo "OrbStack Kubernetes workloads (M5):"
  kubectl get pods,deployments,statefulsets --namespace bankstream
fi
echo "MinIO console: http://localhost:9001"
echo "Kafka host listener: localhost:29092"
echo "PostgreSQL: localhost:5432"
echo "Airflow (M2): http://localhost:8080"
echo "Trino (M2): http://localhost:8081"
echo "Superset (M3): http://localhost:8082"
echo "MLflow (M4): http://127.0.0.1:5000"
echo "FastAPI scoring docs (M4): http://localhost:8000/docs"
echo "M5 host producer: ./scripts/produce-m5.sh --count 1000"
