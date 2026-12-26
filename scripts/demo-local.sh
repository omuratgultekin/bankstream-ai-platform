#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
if ! docker info >/dev/null 2>&1; then
  echo "Docker is unavailable. Start OrbStack or select a reachable DOCKER_CONTEXT." >&2
  exit 1
fi
exec ./scripts/start-demo.sh "$@"
