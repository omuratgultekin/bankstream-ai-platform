#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/orbstack.sh
bankstream_require_orbstack_docker

[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Select the OrbStack kubectl context first" >&2
  exit 1
}
postgres_ip="$(kubectl get service bankstream-postgres --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
broker="$(bankstream_orbstack_node_ipv4)"
broker_port="$(kubectl get service bankstream-kafka-external --namespace bankstream -o jsonpath='{.spec.ports[0].nodePort}')"
[[ -n "$postgres_ip" && -n "$minio_ip" && -n "$broker" && -n "$broker_port" ]] || { echo "M5 Kafka/storage services are missing" >&2; exit 1; }
BANKSTREAM_KAFKA_BOOTSTRAP_SERVERS="$broker:$broker_port" BANKSTREAM_S3_ENDPOINT="http://$minio_ip:9000" \
  docker compose --profile jobs up --build spark
