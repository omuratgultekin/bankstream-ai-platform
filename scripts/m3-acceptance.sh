#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
if ! docker info >/dev/null 2>&1; then
  echo "Docker is not reachable through context '$DOCKER_CONTEXT'. Open OrbStack first."
  exit 1
fi
"$ROOT/scripts/start-m3.sh"
for attempt in $(seq 1 90); do
  health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' bankstream-ai-superset-1 2>/dev/null || true)"
  if [[ "$health" == healthy ]]; then break; fi
  if (( attempt == 90 )); then
    docker compose --profile m2 --profile m3 ps -a
    docker compose --profile m2 --profile m3 logs --tail=100 superset-init superset
    exit 1
  fi
  sleep 10
done
PYTHONPATH=src .venv/bin/python scripts/m2-acceptance.py
python3 scripts/m3-acceptance.py
