#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
./scripts/start.sh
echo "Starting Airflow and Trino (M2 profile)..."
docker compose --profile m2 up -d --build airflow trino
echo "M2 services are starting. Check ./scripts/status.sh for health."
echo "Airflow: http://localhost:8080 | Trino: http://localhost:8081"
