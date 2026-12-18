#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
if ! docker info >/dev/null 2>&1; then
  echo "Docker is unavailable. Start OrbStack or select a reachable DOCKER_CONTEXT." >&2
  exit 1
fi
echo "Starting the local BankStream console. Silver data must already exist."
./scripts/start-m4.sh
echo
echo "Console:    http://localhost:8000/"
echo "API docs:   http://localhost:8000/docs"
echo "Superset:   http://localhost:8082"
echo "MLflow:     http://127.0.0.1:5000"
echo "Walkthrough: docs/portfolio-demo.md"
