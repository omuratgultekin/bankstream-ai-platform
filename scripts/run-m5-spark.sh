#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Select the OrbStack kubectl context first" >&2
  exit 1
}
postgres_ip="$(kubectl get service bankstream-postgres --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
[[ -n "$postgres_ip" && -n "$minio_ip" ]] || { echo "M5 storage services are missing" >&2; exit 1; }
BANKSTREAM_POSTGRES_HOST="$postgres_ip" BANKSTREAM_S3_ENDPOINT="http://$minio_ip:9000" \
  docker compose --profile jobs up --build spark
