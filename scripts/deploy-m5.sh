#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/orbstack.sh

command -v docker >/dev/null || { echo "Docker is required" >&2; exit 1; }
command -v kubectl >/dev/null || { echo "kubectl is required" >&2; exit 1; }
command -v helm >/dev/null || { echo "Helm is required (brew install helm)" >&2; exit 1; }
[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Refusing to deploy: current kubectl context is not orbstack" >&2
  exit 1
}
bankstream_require_orbstack_docker

echo "Building the local ARM64 model image..."
docker build --platform linux/arm64 -t bankstream-ai-model-api:local -f ml/Dockerfile .
./scripts/deploy-m5-storage.sh
kafka_node="$(bankstream_orbstack_node_ipv4)"
mlflow_container="$(docker compose ps -q mlflow)"

echo "Preparing the Helm release and its persistent model store..."
kubectl create namespace bankstream --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install bankstream infrastructure/kubernetes/bankstream \
  --namespace bankstream \
  --values infrastructure/kubernetes/bankstream/values-orbstack.yaml \
  --set-string kafka.service.advertisedHost="$kafka_node" \
  --set modelApi.enabled=false --set mlflow.replicas=0
kubectl apply -f scripts/m5-seed-pod.yaml
kubectl wait --namespace bankstream --for=condition=Ready pod/bankstream-mlflow-seed --timeout=180s

[[ -n "$mlflow_container" ]] || {
  echo "M4 MLflow is not running. Start it with ./scripts/start-m4.sh first." >&2
  exit 1
}
docker exec "$mlflow_container" test -s /mlflow/active/manifest.json || {
  echo "No trained M4 model found. Run ./scripts/train-m4.sh first." >&2
  exit 1
}

archive="$(mktemp -t bankstream-m5-mlflow).tar.gz"
trap 'rm -f "$archive"' EXIT
docker exec "$mlflow_container" python -c 'import sqlite3; src=sqlite3.connect("/mlflow/mlflow.db"); dst=sqlite3.connect("/tmp/m5-mlflow.db"); src.backup(dst); dst.close(); src.close()'
docker exec "$mlflow_container" sh -c 'rm -rf /tmp/m5-mlflow-export && mkdir -p /tmp/m5-mlflow-export && cp -a /mlflow/artifacts /mlflow/active /tmp/m5-mlflow-export/ && cp /tmp/m5-mlflow.db /tmp/m5-mlflow-export/mlflow.db && tar -C /tmp/m5-mlflow-export -czf /tmp/m5-mlflow.tar.gz .'
docker cp "$mlflow_container:/tmp/m5-mlflow.tar.gz" "$archive"
kubectl cp "$archive" bankstream/bankstream-mlflow-seed:/tmp/m5-mlflow.tar.gz
kubectl exec --namespace bankstream bankstream-mlflow-seed -- tar --no-same-owner --no-same-permissions -m -xzf /tmp/m5-mlflow.tar.gz -C /mlflow
kubectl delete pod --namespace bankstream bankstream-mlflow-seed --wait=true

echo "Starting MLflow and the scoring API on Kubernetes..."
helm upgrade --install bankstream infrastructure/kubernetes/bankstream --namespace bankstream --reset-values \
  --values infrastructure/kubernetes/bankstream/values-orbstack.yaml \
  --set-string kafka.service.advertisedHost="$kafka_node"
kubectl rollout status --namespace bankstream deployment/bankstream-mlflow --timeout=180s
kubectl rollout status --namespace bankstream deployment/bankstream-model-api --timeout=180s
kubectl get pods,pvc,services --namespace bankstream
echo "M5 local scoring endpoint is ready. Run ./scripts/m5-acceptance.sh to verify it."
