#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

command -v docker >/dev/null || { echo "Docker is required" >&2; exit 1; }
./scripts/start-m4.sh

for service in bankstream-ai-mlflow-1 bankstream-ai-model-api-1; do
  for attempt in $(seq 1 60); do
    state="$(docker inspect --format '{{.State.Health.Status}}' "$service" 2>/dev/null || true)"
    [[ "$state" == healthy ]] && break
    if [[ "$state" == unhealthy ]]; then
      docker logs --tail 100 "$service"
      exit 1
    fi
    sleep 3
  done
  [[ "$(docker inspect --format '{{.State.Health.Status}}' "$service")" == healthy ]] || {
    docker logs --tail 100 "$service"
    echo "Timed out waiting for $service" >&2
    exit 1
  }
done

PYTHONPATH=src .venv/bin/python scripts/m2-acceptance.py
PYTHONPATH=src .venv/bin/python scripts/m3-acceptance.py
docker compose --profile m2 --profile m4 run --rm --no-deps m4-bootstrap python -m pytest -p no:cacheprovider /app/ml/tests -q
.venv/bin/python scripts/m4-acceptance.py
