#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

PYTHON="${PYTHON:-.venv/bin/python}"
KAFKA_BOOTSTRAP="${BANKSTREAM_FLOCI_KAFKA_BOOTSTRAP:-kafka:9092}"
KAFKA_HOST_BOOTSTRAP="${BANKSTREAM_FLOCI_KAFKA_HOST_BOOTSTRAP:-localhost:29092}"
S3_ENDPOINT="http://host.docker.internal:4566"
run_id="${BANKSTREAM_FLOCI_RUN_ID:-$(date -u +%Y%m%d-%H%M%S)-$$}"
topic="bankstream_floci_${run_id//-/_}"
bucket="${BANKSTREAM_FLOCI_BUCKET:-bankstream-floci-${run_id}}"
root_path="acceptance/$run_id"
bronze="s3a://$bucket/$root_path/bronze"
quarantine="s3a://$bucket/$root_path/quarantine"
checkpoint="s3a://$bucket/$root_path/checkpoint"
spark_log="$(mktemp)"
verify_log="$(mktemp)"

command -v aws >/dev/null 2>&1 || { echo "AWS CLI v2 is required (brew install awscli)." >&2; exit 1; }
[[ -x "$PYTHON" ]] || { echo "Project Python not found: $PYTHON" >&2; exit 1; }
[[ "$(docker context show)" == "orbstack" ]] || {
  echo "This acceptance run uses the project's OrbStack Docker network; set DOCKER_CONTEXT=orbstack." >&2
  exit 1
}
if ! docker image inspect bankstream-ai-spark:local >/dev/null 2>&1; then
  echo "The BankStream Spark image is not available. Build it first with: docker compose --profile jobs build spark" >&2
  exit 1
fi

./scripts/floci-up.sh
docker compose up -d kafka
for _ in $(seq 1 40); do
  if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1 >/dev/null

export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
FLOCI_S3_REGION="$AWS_DEFAULT_REGION"
cleanup() {
  if [[ "${BANKSTREAM_FLOCI_KEEP_BUCKET:-0}" != "1" ]]; then
    aws --endpoint-url=http://127.0.0.1:4566 s3 rm "s3://$bucket/" --recursive >/dev/null 2>&1 || true
    aws --endpoint-url=http://127.0.0.1:4566 s3api delete-bucket --bucket "$bucket" >/dev/null 2>&1 || true
  fi
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --delete --topic "$topic" >/dev/null 2>&1 || true
  rm -f "$spark_log" "$verify_log"
}
trap cleanup EXIT

aws --endpoint-url=http://127.0.0.1:4566 s3api create-bucket --bucket "$bucket" >/dev/null

KAFKA_BOOTSTRAP_SERVERS="$KAFKA_HOST_BOOTSTRAP" KAFKA_TOPIC="$topic" PYTHONPATH=src \
  "$PYTHON" -m bankstream.producer --count 25 --seed 2718 --malformed 3

spark_submit=(/opt/spark/bin/spark-submit --master 'local[2]'
  --conf spark.jars.ivySettings=/app/spark/ivysettings.xml
  --conf spark.jars.ivy=/opt/spark/.ivy2
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4)

if ! docker run --rm --network bankstream-ai_default \
  -e BANKSTREAM_STREAMING_TRIGGER=available-now \
  -e KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP" -e KAFKA_TOPIC="$topic" \
  -e S3_AUTH_MODE=floci -e S3_ENDPOINT="$S3_ENDPOINT" \
  -e FLOCI_ACCESS_KEY_ID=floci -e FLOCI_SECRET_ACCESS_KEY=floci \
  -e FLOCI_S3_REGION="$FLOCI_S3_REGION" \
  -e AWS_REGION="$FLOCI_S3_REGION" -e AWS_DEFAULT_REGION="$FLOCI_S3_REGION" \
  -e BANKSTREAM_BRONZE_PATH="$bronze" -e BANKSTREAM_QUARANTINE_PATH="$quarantine" \
  -e BANKSTREAM_STREAM_CHECKPOINT="$checkpoint" \
  -v "$ROOT/lakehouse/s3_config.py:/app/spark/s3_config.py:ro" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/stream_to_minio.py >"$spark_log" 2>&1; then
  tail -n 100 "$spark_log" >&2
  exit 1
fi

if ! docker run --rm --network bankstream-ai_default \
  -e S3_AUTH_MODE=floci -e S3_ENDPOINT="$S3_ENDPOINT" \
  -e FLOCI_ACCESS_KEY_ID=floci -e FLOCI_SECRET_ACCESS_KEY=floci \
  -e FLOCI_S3_REGION="$FLOCI_S3_REGION" \
  -e AWS_REGION="$FLOCI_S3_REGION" -e AWS_DEFAULT_REGION="$FLOCI_S3_REGION" \
  -e BANKSTREAM_BRONZE_PATH="$bronze" -e BANKSTREAM_QUARANTINE_PATH="$quarantine" \
  -v "$ROOT/lakehouse/s3_config.py:/app/spark/s3_config.py:ro" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/verify_minio.py >"$verify_log" 2>&1; then
  tail -n 100 "$verify_log" >&2
  exit 1
fi
result="$(grep 'ACCEPTANCE_RESULT' "$verify_log")"
printf '%s\n' "$result"
echo "$result" | grep -Eq 'rows=25 unique=25 quarantined_records=3'
echo "PASS: Spark read Kafka events and wrote/read Bronze and quarantine through Floci S3 ($S3_ENDPOINT)."
echo "FLOCI_ACCEPTANCE_BUCKET=$bucket"
echo "FLOCI_ACCEPTANCE_ROOT=s3://$bucket/$root_path/"
