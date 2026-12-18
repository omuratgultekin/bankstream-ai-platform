#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
prefix="${1:?Usage: ./scripts/train-history.sh <customer-prefix>}"
docker compose --profile m2 --profile m4 build model-api m4-bootstrap
docker compose --profile m2 --profile m4 run --rm --no-deps \
  -e BANKSTREAM_MODEL_VARIANT=history -e "BANKSTREAM_CUSTOMER_PREFIX=$prefix" \
  m4-bootstrap python -m bankstream_ml.training
docker compose --profile m2 --profile m4 up -d --no-deps --force-recreate model-api
