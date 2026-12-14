#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

helm lint infrastructure/kubernetes/bankstream
helm template bankstream infrastructure/kubernetes/bankstream --namespace bankstream >/dev/null
kubectl wait --namespace bankstream --for=condition=Ready pod -l app.kubernetes.io/component=model-api --timeout=180s

port=18000
kubectl port-forward --namespace bankstream service/bankstream-model-api "$port:8000" >/tmp/bankstream-m5-port-forward.log 2>&1 &
forward_pid=$!
trap 'kill "$forward_pid" 2>/dev/null || true' EXIT
for attempt in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:$port/health" >/dev/null 2>&1; then break; fi
  sleep 1
done
BANKSTREAM_M5_URL="http://127.0.0.1:$port" .venv/bin/python scripts/m5-acceptance.py
