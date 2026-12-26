#!/usr/bin/env bash
# Stop the Compose demo and optional services, retaining named volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
if [[ "$(kubectl config current-context 2>/dev/null || true)" == orbstack ]] &&
   [[ "$(kubectl get deployment bankstream-spark-streaming -n bankstream -o jsonpath='{.spec.replicas}' 2>/dev/null || true)" =~ ^[1-9][0-9]*$ ]]; then
  echo "M5 is active and shares Compose services. Stop the selected services explicitly after reviewing the M5 deployment." >&2
  exit 1
fi
docker compose --profile jobs --profile m2 --profile m3 --profile m4 --profile risk-stream --profile observability stop
echo "Compose demo stopped. Named volumes and data were retained."
