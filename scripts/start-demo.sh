#!/usr/bin/env bash
# Start the local Compose demo. BI and operational monitoring are opt-in.
set -euo pipefail
cd "$(dirname "$0")/.."
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
bi=0
ops=0
for arg in "$@"; do
  case "$arg" in
    --bi) bi=1 ;;
    --ops) ops=1 ;;
    --help|-h) echo "Usage: $0 [--bi] [--ops]"; exit 0 ;;
    *) echo "Unknown option: $arg" >&2; exit 2 ;;
  esac
done
if ! docker info >/dev/null 2>&1; then
  echo "Docker is unavailable in context $DOCKER_CONTEXT." >&2
  exit 1
fi
if [[ "$(kubectl config current-context 2>/dev/null || true)" == orbstack ]] &&
   [[ "$(kubectl get deployment bankstream-spark-streaming -n bankstream -o jsonpath='{.spec.replicas}' 2>/dev/null || true)" =~ ^[1-9][0-9]*$ ]]; then
  echo "M5 Kubernetes Spark is active. Use scripts/start-m5-integrated.sh for that deployment." >&2
  exit 1
fi
[[ -f .env ]] || cp .env.example .env
./scripts/init-local-security.sh
export BANKSTREAM_FORCE_COMPOSE_SPARK=1
./scripts/start-m2.sh
docker compose --profile m2 up -d --wait --wait-timeout 600 airflow trino

# A fresh installation has no Bronze yet. Publish one deterministic sample.
if ! docker compose exec -T airflow python -c 'from lakehouse.bronze_ready import bronze_ready; raise SystemExit(0 if bronze_ready() else 1)' >/dev/null 2>&1; then
  echo "Publishing 1,000 synthetic transactions to the local Kafka topic."
  PYTHONPATH=src python3 -c 'import json; from bankstream.events import generate_transactions; [print(json.dumps(event)) for event in generate_transactions(1000, 42)]' |
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "${BANKSTREAM_KAFKA_TOPIC:-transactions}"
fi
docker compose exec -T airflow python -c '
import time
from lakehouse.bronze_ready import bronze_ready
for _ in range(180):
    if bronze_ready(): break
    time.sleep(5)
else: raise SystemExit("Timed out waiting for committed Bronze data")
'

if ! docker compose exec -T trino trino --execute 'SELECT count(*) FROM iceberg.silver.transactions' >/dev/null 2>&1; then
  run_id="$(docker compose exec -T airflow python -c "import sqlite3; c=sqlite3.connect('/opt/airflow/data/airflow.db'); r=c.execute(\"select run_id from dag_run where dag_id='bankstream_lakehouse_batch' and state in ('running','queued') order by id desc limit 1\").fetchone(); print(r[0] if r else '')")"
  if [[ -z "$run_id" ]]; then
    run_id="demo-bootstrap-$(date -u +%Y%m%dT%H%M%S)-$$"
    echo "Starting the lakehouse batch through Airflow."
    triggered=0
    for _ in $(seq 1 60); do
      if docker compose exec -T airflow airflow dags trigger --run-id "$run_id" bankstream_lakehouse_batch >/dev/null 2>&1; then
        triggered=1
        break
      fi
      sleep 5
    done
    [[ "$triggered" == 1 ]] || { echo "Could not trigger the Airflow DAG." >&2; exit 1; }
  else
    echo "Waiting for the active lakehouse batch through Airflow."
  fi
  state=none
  for _ in $(seq 1 240); do
    state="$(docker compose exec -T airflow python -c "import sqlite3; c=sqlite3.connect('/opt/airflow/data/airflow.db'); r=c.execute('select state from dag_run where run_id=?',('$run_id',)).fetchone(); print(r[0] if r else 'none')")"
    [[ "$state" == success || "$state" == failed ]] && break
    sleep 5
  done
  [[ "$state" == success ]] || { echo "Lakehouse DAG ended with state $state. Inspect Airflow logs." >&2; exit 1; }
fi

echo "Starting MLflow, scoring API and risk stream."
docker compose --profile m2 --profile m4 --profile risk-stream up -d --build --wait --wait-timeout 1200 model-api risk-stream
if [[ "$bi" == 1 ]]; then
  python3 scripts/prepare-m3-env.py
  docker compose --profile m2 --profile m3 up -d --build --wait --wait-timeout 1200 superset
fi
if [[ "$ops" == 1 ]]; then
  docker compose --profile observability up -d --wait --wait-timeout 300 prometheus grafana
fi
echo "Console: http://localhost:8000/"
echo "MLflow: http://127.0.0.1:5000"
[[ "$bi" == 1 ]] && echo "Superset: http://localhost:8082"
[[ "$ops" == 1 ]] && echo "Grafana: http://localhost:3000"
exit 0
