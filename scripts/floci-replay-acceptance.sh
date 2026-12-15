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
topic="bankstream_floci_replay_${run_id//-/_}"
bucket="bankstream-floci-replay-${run_id}"
root_path="acceptance/$run_id"
bronze="s3a://$bucket/$root_path/bronze"
quarantine="s3a://$bucket/$root_path/quarantine"
checkpoint="s3a://$bucket/$root_path/checkpoint"
crash_job="bankstream-floci-replay-crash"
spark_log="$(mktemp)"
verify_log="$(mktemp)"

command -v aws >/dev/null || { echo "AWS CLI v2 is required." >&2; exit 1; }
[[ -x "$PYTHON" ]] || { echo "Project Python not found: $PYTHON" >&2; exit 1; }
[[ "$(docker context show)" == "$DOCKER_CONTEXT" ]] || { echo "Docker context must be $DOCKER_CONTEXT." >&2; exit 1; }
docker image inspect bankstream-ai-spark:local >/dev/null || {
  echo "Build Spark image first: docker compose --profile jobs build spark" >&2; exit 1;
}
curl --fail --silent http://127.0.0.1:4566/_floci/health >/dev/null || {
  echo "Start Floci first with ./scripts/floci-up.sh" >&2; exit 1;
}

export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
created_topic=0
created_bucket=0
cleanup() {
  status=$?
  set +e
  docker rm -f "$crash_job" >/dev/null 2>&1
  if (( created_topic )); then
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka:9092 --delete --topic "$topic" >/dev/null 2>&1
  fi
  if (( created_bucket )) && [[ "${BANKSTREAM_FLOCI_KEEP_BUCKET:-0}" != "1" ]]; then
    aws --endpoint-url=http://127.0.0.1:4566 s3 rm "s3://$bucket/" --recursive >/dev/null 2>&1
    aws --endpoint-url=http://127.0.0.1:4566 s3api delete-bucket --bucket "$bucket" >/dev/null 2>&1
  fi
  rm -f "$spark_log" "$verify_log"
  exit "$status"
}
trap cleanup EXIT INT TERM

docker compose up -d kafka >/dev/null
for _ in $(seq 1 40); do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1 && break
  sleep 2
done
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1 >/dev/null
created_topic=1
aws --endpoint-url=http://127.0.0.1:4566 s3api create-bucket --bucket "$bucket" >/dev/null
created_bucket=1

KAFKA_BOOTSTRAP_SERVERS="$KAFKA_HOST_BOOTSTRAP" KAFKA_TOPIC="$topic" PYTHONPATH=src \
  "$PYTHON" -m bankstream.producer --count 1000 --seed 4201 --malformed 3

spark_submit=(/opt/spark/bin/spark-submit --master 'local[2]'
  --conf spark.jars.ivySettings=/app/spark/ivysettings.xml
  --conf spark.jars.ivy=/opt/spark/.ivy2
  --conf spark.sql.shuffle.partitions=4
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4)
spark_env=(
  -e BANKSTREAM_STREAMING_TRIGGER=available-now
  -e KAFKA_BOOTSTRAP_SERVERS="$KAFKA_BOOTSTRAP" -e KAFKA_TOPIC="$topic"
  -e S3_AUTH_MODE=floci -e S3_ENDPOINT="$S3_ENDPOINT"
  -e FLOCI_ACCESS_KEY_ID=floci -e FLOCI_SECRET_ACCESS_KEY=floci
  -e FLOCI_S3_REGION=us-east-1 -e AWS_REGION=us-east-1 -e AWS_DEFAULT_REGION=us-east-1
  -e BANKSTREAM_BRONZE_PATH="$bronze" -e BANKSTREAM_QUARANTINE_PATH="$quarantine"
  -e BANKSTREAM_STREAM_CHECKPOINT="$checkpoint"
  -v "$ROOT/spark/kafka_config.py:/app/spark/kafka_config.py:ro"
  -v "$ROOT/spark/stream_to_minio.py:/app/spark/stream_to_minio.py:ro"
  -v "$ROOT/lakehouse/s3_config.py:/app/spark/s3_config.py:ro"
)

docker run -d --name "$crash_job" --network bankstream-ai_default \
  "${spark_env[@]}" -e BANKSTREAM_TEST_BATCH_DELAY_AFTER_WRITE_SECONDS=120 \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/stream_to_minio.py >/dev/null

echo "Waiting for Spark to write batch 0 and enter the injected post-write pause..."
paused=0
deadline=$((SECONDS + 240))
while (( SECONDS < deadline )); do
  docker logs "$crash_job" >"$spark_log" 2>&1 || true
  if grep -q 'BANKSTREAM_TEST_BATCH_POST_WRITE_PAUSE batch_id=0' "$spark_log"; then paused=1; break; fi
  state="$(docker inspect -f '{{.State.Status}}' "$crash_job" 2>/dev/null || true)"
  if [[ "$state" == exited ]]; then cat "$spark_log" >&2; exit 1; fi
  sleep 2
done
if (( ! paused )); then cat "$spark_log" >&2; echo "Spark never reached the injected batch pause." >&2; exit 1; fi
echo "PASS: Spark wrote Bronze batch 0 but has not returned from foreachBatch; terminating only the disposable acceptance container."
docker rm -f "$crash_job" >/dev/null

if ! docker run --rm --network bankstream-ai_default "${spark_env[@]}" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/stream_to_minio.py >"$spark_log" 2>&1; then
  tail -n 100 "$spark_log" >&2; exit 1
fi
echo "PASS: Spark restarted with the same checkpoint and replayed the post-write interrupted batch."

KAFKA_BOOTSTRAP_SERVERS="$KAFKA_HOST_BOOTSTRAP" KAFKA_TOPIC="$topic" PYTHONPATH=src \
  "$PYTHON" -m bankstream.producer --count 500 --seed 4202 --start-id 1000 --malformed 2
if ! docker run --rm --network bankstream-ai_default "${spark_env[@]}" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/stream_to_minio.py >"$spark_log" 2>&1; then
  tail -n 100 "$spark_log" >&2; exit 1
fi
echo "PASS: Same checkpoint consumed a second appended batch without replaying the first offsets."

if ! docker run --rm --network bankstream-ai_default \
  -e S3_AUTH_MODE=floci -e S3_ENDPOINT="$S3_ENDPOINT" \
  -e FLOCI_ACCESS_KEY_ID=floci -e FLOCI_SECRET_ACCESS_KEY=floci \
  -e FLOCI_S3_REGION=us-east-1 -e AWS_REGION=us-east-1 -e AWS_DEFAULT_REGION=us-east-1 \
  -e BANKSTREAM_BRONZE_PATH="$bronze" -e BANKSTREAM_QUARANTINE_PATH="$quarantine" \
  -v "$ROOT/lakehouse/s3_config.py:/app/spark/s3_config.py:ro" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/verify_minio.py >"$verify_log" 2>&1; then
  tail -n 100 "$verify_log" >&2; exit 1
fi
result="$(grep 'ACCEPTANCE_RESULT' "$verify_log")"
echo "$result"
echo "$result" | grep -Eq 'rows=1500 unique=1500 quarantined_records=5'
echo "PASS: Floci S3 checkpoint recovery + append acceptance (1,500 unique Bronze rows, 5 quarantined records)."
