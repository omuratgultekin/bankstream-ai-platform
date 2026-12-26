#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
"$ROOT/scripts/start-m2.sh"
docker compose --profile m2 --profile m4 up -d --build mlflow
for attempt in $(seq 1 60); do
  health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' bankstream-ai-mlflow-1 2>/dev/null || true)"
  if [[ "$health" == healthy ]]; then break; fi
  if (( attempt == 60 )); then
    docker compose --profile m2 --profile m4 logs --tail=100 mlflow
    exit 1
  fi
  sleep 5
done
docker compose --profile m2 --profile m4 run --build --rm --no-deps m4-bootstrap python -m bankstream_ml.training
docker compose --profile m2 --profile m4 up -d --build --force-recreate model-api
echo "Model retrained from Silver. API: http://localhost:8000/docs"
