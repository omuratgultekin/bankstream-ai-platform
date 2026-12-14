#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/orbstack.sh

[[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]] || {
  echo "M5 producer requires the OrbStack Kubernetes context" >&2
  exit 1
}
node_ip="$(bankstream_orbstack_node_ipv4)"
node_port="$(kubectl get service bankstream-kafka-external --namespace bankstream -o jsonpath='{.spec.ports[0].nodePort}')"
[[ -n "$node_ip" && -n "$node_port" ]] || { echo "M5 Kafka NodePort is unavailable" >&2; exit 1; }

KAFKA_BOOTSTRAP_SERVERS="$node_ip:$node_port" PYTHONPATH=src \
  .venv/bin/python -m bankstream.producer "$@"
