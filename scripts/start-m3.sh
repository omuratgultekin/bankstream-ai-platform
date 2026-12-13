#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
"$ROOT/scripts/start-m2.sh"
python3 "$ROOT/scripts/prepare-m3-env.py"
docker compose --profile m2 --profile m3 up -d --build superset
echo "Superset: http://localhost:8082"
echo "Login username: $(sed -n 's/^SUPERSET_ADMIN_USERNAME=//p' .env | tail -1)"
echo "Password is stored locally in .env."
