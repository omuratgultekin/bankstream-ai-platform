#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose --profile jobs --profile m2 --profile m3 --profile m4 up -d --build --force-recreate airflow trino superset model-api spark
docker compose --profile m2 --profile m3 --profile m4 ps
echo "Compose services now use the original Compose PostgreSQL and MinIO endpoints."
