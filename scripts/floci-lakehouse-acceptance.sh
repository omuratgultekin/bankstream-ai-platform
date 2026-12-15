#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

run_id="$(date -u +%Y%m%d-%H%M%S)-$$"
safe_id="${run_id//[^a-zA-Z0-9_]/_}"
schema="floci_m2_$safe_id"
bucket="bankstream-floci-$run_id"
root_path="acceptance/$run_id"
silver_table="iceberg.$schema.transactions"
gold_table="iceberg.$schema.daily_transaction_summary"
trino_name="bankstream-floci-trino-$safe_id"
spark_log="$(mktemp)"
trino_log="$(mktemp)"
trino_port=""
catalog_host="$(docker compose exec -T airflow printenv POSTGRES_HOST)"
export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""

[[ "$(docker context show)" == "orbstack" ]] || {
  echo "This acceptance uses the OrbStack Docker network; set DOCKER_CONTEXT=orbstack." >&2
  exit 1
}
docker image inspect bankstream-ai-spark:local >/dev/null 2>&1 || {
  echo "Build the BankStream Spark image first: docker compose --profile jobs build spark" >&2
  exit 1
}
docker image inspect trinodb/trino:484 >/dev/null 2>&1 || {
  echo "The project Trino image is unavailable locally; start the M2 Compose stack first." >&2
  exit 1
}

cleanup() {
  if docker container inspect "$trino_name" >/dev/null 2>&1; then
    docker stop "$trino_name" >/dev/null 2>&1 || true
  fi
  docker compose exec -T -e FLOCI_ACCEPTANCE_SCHEMA="$schema" airflow python -c \
    'import os, psycopg2; c=psycopg2.connect(host=os.environ["POSTGRES_HOST"],dbname=os.environ.get("POSTGRES_DB","bankstream"),user=os.environ.get("POSTGRES_USER","bankstream"),password=os.environ["POSTGRES_PASSWORD"]); q=c.cursor(); q.execute("DELETE FROM iceberg_tables WHERE catalog_name=%s AND table_namespace=%s",("iceberg",os.environ["FLOCI_ACCEPTANCE_SCHEMA"])); q.execute("DELETE FROM iceberg_namespace_properties WHERE catalog_name=%s AND namespace=%s",("iceberg",os.environ["FLOCI_ACCEPTANCE_SCHEMA"])); c.commit(); c.close()' \
    >/dev/null 2>&1 || true
  aws --endpoint-url=http://127.0.0.1:4566 s3 rm "s3://$bucket/" --recursive >/dev/null 2>&1 || true
  aws --endpoint-url=http://127.0.0.1:4566 s3api delete-bucket --bucket "$bucket" >/dev/null 2>&1 || true
  rm -f "$spark_log" "$trino_log"
}
trap cleanup EXIT

export BANKSTREAM_FLOCI_RUN_ID="$run_id"
export BANKSTREAM_FLOCI_BUCKET="$bucket"
export BANKSTREAM_FLOCI_KEEP_BUCKET=1
./scripts/floci-acceptance.sh

bronze="s3a://$bucket/$root_path/bronze"
quarantine="s3a://$bucket/$root_path/quarantine"
warehouse="s3://$bucket/$root_path/warehouse"
if ! docker compose exec -T \
  -e S3_AUTH_MODE=floci \
  -e S3_ENDPOINT=http://host.docker.internal:4566 \
  -e FLOCI_ACCESS_KEY_ID=floci \
  -e FLOCI_SECRET_ACCESS_KEY=floci \
  -e FLOCI_S3_REGION=us-east-1 \
  -e BANKSTREAM_BRONZE_PATH="$bronze" \
  -e BANKSTREAM_QUARANTINE_PATH="$quarantine" \
  -e BANKSTREAM_WAREHOUSE="$warehouse" \
  -e BANKSTREAM_SILVER_TABLE="$silver_table" \
  -e BANKSTREAM_GOLD_TABLE="$gold_table" \
  airflow airflow dags test bankstream_lakehouse_batch "${BANKSTREAM_FLOCI_AIRFLOW_TEST_DATE:-2026-12-15}" >"$spark_log" 2>&1; then
  tail -n 100 "$spark_log" >&2
  exit 1
fi
grep 'M2_QUALITY_RESULT' "$spark_log"
grep 'M2_BATCH_RESULT' "$spark_log"
catalog_tables="$(docker compose exec -T -e FLOCI_ACCEPTANCE_SCHEMA="$schema" airflow python -c \
  'import os, psycopg2; c=psycopg2.connect(host=os.environ["POSTGRES_HOST"],dbname=os.environ.get("POSTGRES_DB","bankstream"),user=os.environ.get("POSTGRES_USER","bankstream"),password=os.environ["POSTGRES_PASSWORD"]); q=c.cursor(); q.execute("SELECT count(*) FROM iceberg_tables WHERE catalog_name=%s AND table_namespace=%s",("iceberg",os.environ["FLOCI_ACCEPTANCE_SCHEMA"])); print(q.fetchone()[0]); c.close()')"
if [[ "$catalog_tables" != "2" ]]; then
  echo "Expected two Floci acceptance tables in the JDBC catalog; found $catalog_tables." >&2
  exit 1
fi
echo "PASS: JDBC Iceberg catalog registered both isolated tables in namespace $schema."

postgres_password="$(docker compose exec -T airflow printenv POSTGRES_PASSWORD)"
docker run -d --rm \
  --name "$trino_name" \
  --network bankstream-ai_default \
  --memory 2g \
  -p 127.0.0.1::8080 \
  -e JVM_MAX_HEAP_SIZE=1G \
  -e TRINO_POSTGRES_HOST="$catalog_host" \
  -e POSTGRES_PASSWORD="$postgres_password" \
  -e TRINO_MINIO_ENDPOINT=http://host.docker.internal:4566 \
  -e MINIO_ROOT_USER=floci \
  -e MINIO_ROOT_PASSWORD=floci \
  -v "$ROOT/trino/catalog/iceberg.properties:/etc/trino/catalog/iceberg.properties:ro" \
  trinodb/trino:484 >/dev/null
trino_port="$(docker port "$trino_name" 8080/tcp | awk -F: '{print $NF}')"
trino_url="http://127.0.0.1:$trino_port"
ready=0
for _ in $(seq 1 90); do
  info="$(curl --silent --fail "$trino_url/v1/info" 2>/dev/null || true)"
  if [[ -n "$info" ]] && [[ "$(printf '%s' "$info" | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin).get("starting", True))' 2>/dev/null)" == "False" ]]; then
      ready=1
      break
  fi
  sleep 2
done
if [[ "$ready" != "1" ]]; then
  docker logs "$trino_name" >"$trino_log" 2>&1 || true
  tail -n 100 "$trino_log" >&2
  echo "Temporary Trino did not become ready." >&2
  exit 1
fi

TRINO_URL="$trino_url" TRINO_ACCEPTANCE_SCHEMA="$schema" TRINO_EXPECTED_ROWS=25 \
  .venv/bin/python scripts/floci-trino-acceptance.py
echo "PASS: Floci S3 → Spark Bronze → Iceberg Silver/Gold → Trino read path ($bucket)."
