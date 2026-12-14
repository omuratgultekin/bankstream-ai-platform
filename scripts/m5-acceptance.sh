#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/orbstack.sh
bankstream_require_orbstack_docker
if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi

helm lint infrastructure/kubernetes/bankstream
helm template bankstream infrastructure/kubernetes/bankstream --namespace bankstream >/dev/null
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=model-api --timeout=180s
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=postgres --timeout=180s
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=minio --timeout=180s
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=kafka --timeout=240s
if kubectl get deployment bankstream-spark-streaming --namespace bankstream >/dev/null 2>&1; then
  kubectl rollout status --namespace bankstream deployment/bankstream-spark-streaming --timeout=300s
fi

kafka_node="$(bankstream_orbstack_node_ipv4)"
kafka_port="$(kubectl get service bankstream-kafka-external --namespace bankstream -o jsonpath='{.spec.ports[0].nodePort}')"
kafka_bootstrap="$kafka_node:$kafka_port"
docker run --rm --network bankstream-ai_default apache/kafka:3.9.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$kafka_bootstrap" \
  --create --if-not-exists --topic transactions --partitions 1 --replication-factor 1 >/dev/null
docker run --rm --network bankstream-ai_default apache/kafka:3.9.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$kafka_bootstrap" --list | grep -qx transactions
echo "PASS Kubernetes Kafka broker and transactions topic: $kafka_bootstrap"

catalog_tables="$(kubectl exec --namespace bankstream statefulset/bankstream-postgres -- psql -U bankstream -d bankstream -Atc "select count(*) from iceberg_tables")"
[[ "$catalog_tables" -ge 2 ]] || { echo "Expected migrated Iceberg catalog tables; found $catalog_tables" >&2; exit 1; }
echo "PASS Kubernetes PostgreSQL catalog: $catalog_tables Iceberg tables"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
parquet_objects="$(docker run --rm --network bankstream-ai_default \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD -e K8S_MINIO_ENDPOINT="http://$minio_ip:9000" \
  --entrypoint /bin/sh heyvaldemar/minio-client:2025.8.13 -ec \
  'mc alias set target "$K8S_MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc find target/bankstream --name "*.parquet" | wc -l')"
[[ "${parquet_objects//[[:space:]]/}" -gt 0 ]] || { echo "No migrated Parquet objects found in Kubernetes MinIO" >&2; exit 1; }
echo "PASS Kubernetes MinIO migrated Parquet objects: ${parquet_objects//[[:space:]]/}"

port=18000
kubectl port-forward --namespace bankstream service/bankstream-model-api "$port:8000" >/tmp/bankstream-m5-port-forward.log 2>&1 &
forward_pid=$!
trap 'kill "$forward_pid" 2>/dev/null || true' EXIT
for attempt in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:$port/health" >/dev/null 2>&1; then break; fi
  sleep 1
done
BANKSTREAM_M5_URL="http://127.0.0.1:$port" .venv/bin/python scripts/m5-acceptance.py
