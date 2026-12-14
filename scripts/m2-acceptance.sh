#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

if ! docker info >/dev/null 2>&1; then
  echo "Docker is not reachable through context '$DOCKER_CONTEXT'. Open OrbStack and retry." >&2
  exit 1
fi

if command -v kubectl >/dev/null && [[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]] \
  && kubectl get service bankstream-postgres --namespace bankstream >/dev/null 2>&1; then
  ./scripts/start-m5-integrated.sh
else
  ./scripts/start-m2.sh
fi
echo "Waiting for Airflow and Trino health checks..."
for _ in $(seq 1 90); do
  airflow_health="$(docker compose --profile m2 ps --format '{{.Service}} {{.Health}}' airflow 2>/dev/null || true)"
  trino_health="$(docker compose --profile m2 ps --format '{{.Service}} {{.Health}}' trino 2>/dev/null || true)"
  if [[ "$airflow_health" == *healthy* && "$trino_health" == *healthy* ]]; then break; fi
  sleep 10
done
if [[ "$airflow_health" != *healthy* || "$trino_health" != *healthy* ]]; then
  docker compose --profile m2 ps -a
  echo "FAIL: Airflow or Trino did not become healthy. Inspect logs with docker compose --profile m2 logs airflow trino." >&2
  exit 1
fi

logical_date="$(date -u +%Y-%m-%dT%H:%M:%S+00:00)"
run_id="m2_acceptance_$(date -u +%Y%m%dT%H%M%SZ)"
docker compose exec -T airflow airflow dags unpause bankstream_lakehouse_batch
docker compose exec -T airflow airflow dags trigger --exec-date "$logical_date" --run-id "$run_id" bankstream_lakehouse_batch
echo "Waiting for Airflow DAG run $run_id..."
state=""
for _ in $(seq 1 90); do
  state="$(docker compose exec -T airflow airflow dags state bankstream_lakehouse_batch "$logical_date" 2>/dev/null | tr -d '\r')"
  [[ "$state" == success || "$state" == failed ]] && break
  sleep 10
done
if [[ "$state" != success ]]; then
  docker compose --profile m2 logs --tail=160 airflow
  echo "FAIL: DAG run ended in state '${state:-timeout}'." >&2
  exit 1
fi
echo "PASS: Airflow DAG run state=$state"
python3 scripts/m2-acceptance.py
