#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
since="${1:?Usage: ./scripts/train-behavioral.sh <UTC timestamp after baseline data>}"
docker compose --profile m2 --profile m4 build model-api m4-bootstrap
docker compose --profile m2 --profile m4 run --rm --no-deps \
  -e BANKSTREAM_MODEL_VARIANT=behavioral -e "BANKSTREAM_TRAIN_SINCE=$since" \
  m4-bootstrap python -m bankstream_ml.training
docker compose --profile m2 --profile m4 up -d --no-deps --force-recreate model-api
