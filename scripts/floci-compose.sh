#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

if [[ $# -eq 0 ]]; then
  echo "Usage: ./scripts/floci-compose.sh <compose arguments>" >&2
  echo "Example: ./scripts/floci-compose.sh up -d spark" >&2
  exit 2
fi

if [[ "$1" == "down" ]]; then
  echo "This Compose project contains services outside the Floci profile. Stop selected services with: ./scripts/floci-compose.sh stop spark airflow trino" >&2
  echo "Use the normal docker compose down command only when you intend to stop the whole project." >&2
  exit 2
fi

./scripts/floci-up.sh >/dev/null
export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
floci_endpoint="http://127.0.0.1:4566"

compose=(docker compose -f compose.yaml -f compose.floci.yaml --profile floci)

if [[ "$1" == "up" ]]; then
  aws --endpoint-url="$floci_endpoint" s3api head-bucket --bucket bankstream >/dev/null 2>&1 || \
    aws --endpoint-url="$floci_endpoint" s3api create-bucket --bucket bankstream >/dev/null
  "${compose[@]}" up -d kafka postgres
fi

exec "${compose[@]}" "$@"
