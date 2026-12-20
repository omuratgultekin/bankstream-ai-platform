#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

if [[ ! -f .env ]]; then
  cp .env.example .env
  echo "Created .env from .env.example. Review the local demo credentials before continuing."
fi

if ! docker info >/dev/null 2>&1; then
  echo "Docker is not reachable through context '$DOCKER_CONTEXT'. Open OrbStack, wait for its engine, then run ./scripts/start.sh again." >&2
  exit 1
fi

echo "Starting Kafka, PostgreSQL, and MinIO..."
docker compose up -d kafka postgres minio init-minio

printf 'Waiting for Kafka'
for _ in $(seq 1 60); do
  if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1; then
    break
  fi
  printf '.'
  sleep 2
done
printf '\n'
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic transactions --partitions 1 --replication-factor 1

printf 'Waiting for PostgreSQL'
for _ in $(seq 1 30); do
  if docker compose exec -T postgres pg_isready -U bankstream -d bankstream >/dev/null 2>&1; then
    break
  fi
  printf '.'
  sleep 2
done
printf '\n'
if [[ "${BANKSTREAM_FORCE_COMPOSE_SPARK:-0}" != "1" ]] \
  && [[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]] \
  && kubectl get deployment bankstream-spark-streaming --namespace bankstream >/dev/null 2>&1 \
  && [[ "$(kubectl get deployment bankstream-spark-streaming --namespace bankstream -o jsonpath='{.spec.replicas}')" != "0" ]]; then
  echo "M5 Kubernetes Spark is active; leaving the Compose Spark consumer stopped."
else
  docker compose --profile jobs up -d --build spark
  echo "First Compose Spark start may take a few minutes to download its connector dependencies."
fi

echo "BankStream M1 is starting. Check service state with ./scripts/status.sh."
