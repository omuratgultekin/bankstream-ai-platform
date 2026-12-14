#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Select the OrbStack kubectl context first" >&2
  exit 1
}
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=postgres --timeout=180s
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=minio --timeout=180s
postgres_ip="$(kubectl get service bankstream-postgres --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
kafka_node="$(kubectl get node orbstack -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}' | awk '{print $1}')"
kafka_port="$(kubectl get service bankstream-kafka-external --namespace bankstream -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null || true)"
[[ -n "$postgres_ip" && -n "$minio_ip" && -n "$kafka_node" && -n "$kafka_port" ]] || { echo "M5 PostgreSQL/MinIO/Kafka services are missing; deploy the M5 services first." >&2; exit 1; }

./scripts/start-m4.sh
echo "Reconnecting Compose analytics/orchestration to Kubernetes PostgreSQL ($postgres_ip) and MinIO ($minio_ip)..."
BANKSTREAM_POSTGRES_HOST="$postgres_ip" \
BANKSTREAM_S3_ENDPOINT="http://$minio_ip:9000" \
BANKSTREAM_KAFKA_BOOTSTRAP_SERVERS="$kafka_node:$kafka_port" \
  docker compose --profile jobs --profile m2 --profile m3 --profile m4 up -d --build --force-recreate airflow trino superset model-api spark
docker run --rm --network bankstream-ai_default apache/kafka:3.9.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$kafka_node:$kafka_port" \
  --create --if-not-exists --topic transactions --partitions 1 --replication-factor 1
docker compose --profile m2 --profile m3 --profile m4 ps
echo "Compose Airflow/Trino/Superset use M5 PostgreSQL/MinIO; Spark consumes M5 Kafka and writes Bronze to M5 MinIO. Publish M5 events with ./scripts/produce-m5.sh --count 1000."
