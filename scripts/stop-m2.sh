#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
docker compose --profile m2 stop airflow trino
echo "Airflow and Trino stopped; persistent data is retained."
