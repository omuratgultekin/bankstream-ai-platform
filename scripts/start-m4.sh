#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
"$ROOT/scripts/start-m3.sh"
echo "Starting MLflow and the local scoring API (M4)..."
docker compose --profile m2 --profile m4 up -d --build model-api
echo "MLflow: http://127.0.0.1:5000"
echo "Scoring API: http://localhost:8000/docs"
echo "BankStream dashboard: http://localhost:8000/"
