#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
./scripts/floci-up.sh >/dev/null
PYTHONPATH=src .venv/bin/python scripts/floci-messaging-acceptance.py
