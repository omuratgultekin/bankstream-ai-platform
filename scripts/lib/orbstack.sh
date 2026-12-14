#!/usr/bin/env bash

bankstream_require_orbstack_docker() {
  local context
  context="$(docker context show 2>/dev/null || true)"
  [[ "$context" == "orbstack" ]] || {
    echo "This M5 workflow needs Docker context 'orbstack' (current: ${context:-unknown})." >&2
    return 1
  }
}

bankstream_orbstack_node_ipv4() {
  local address
  address="$(kubectl get node orbstack -o jsonpath='{range .status.addresses[?(@.type=="InternalIP")]}{.address}{"\n"}{end}' \
    | awk -F: 'NF == 1 && $0 ~ /^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$/ {print; exit}')"
  [[ -n "$address" ]] || { echo "Could not resolve the OrbStack node IPv4 address" >&2; return 1; }
  printf '%s' "$address"
}

bankstream_build_kubernetes_spark_image() {
  bankstream_require_orbstack_docker || return
  docker buildx build --load --platform linux/arm64 \
    --tag bankstream-ai-spark:local --file spark/Dockerfile .
}
