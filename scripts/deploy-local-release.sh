#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
prefix="${1:?Usage: ./scripts/deploy-local-release.sh <customer-prefix>}"
[[ -f .env ]] || cp .env.example .env
./scripts/init-local-security.sh
docker compose --profile m2 --profile m4 build model-api m4-bootstrap risk-stream
docker compose --profile m2 --profile m4 run --rm --no-deps m4-bootstrap python -m pytest -q -p no:cacheprovider ml/tests
./scripts/train-history.sh "$prefix"
docker compose --profile m2 --profile m4 --profile risk-stream up -d --no-deps --force-recreate risk-stream
docker compose --profile m2 --profile m4 --profile risk-stream --profile observability up -d risk-stream prometheus grafana
