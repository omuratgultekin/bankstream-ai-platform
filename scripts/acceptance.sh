#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON="${PYTHON:-.venv/bin/python}"
export PYTHONPATH="${PWD}/src${PYTHONPATH:+:${PYTHONPATH}}"
"$PYTHON" -c 'import boto3, kafka; print("Python acceptance dependencies ready")'
if [[ "${BANKSTREAM_USE_K8S_KAFKA:-0}" == "1" ]]; then
  [[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]] || { echo "Kubernetes Kafka mode requires the OrbStack context" >&2; exit 1; }
  kafka_bootstrap="$(kubectl get node orbstack -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}' | awk '{print $1}')"
  kafka_bootstrap+=" :$(kubectl get service bankstream-kafka-external -n bankstream -o jsonpath='{.spec.ports[0].nodePort}')"
  kafka_bootstrap="${kafka_bootstrap// /}"
  run_id="$(date -u +%Y%m%dT%H%M%SZ)"
  export KAFKA_TOPIC="bankstream_m5_acceptance_$run_id"
  minio_ip="$(kubectl get service bankstream-minio -n bankstream -o jsonpath='{.spec.clusterIP}')"
  export KAFKA_BOOTSTRAP_SERVERS="$kafka_bootstrap"
  export BANKSTREAM_KAFKA_BOOTSTRAP_SERVERS="$kafka_bootstrap"
  export BANKSTREAM_S3_ENDPOINT="http://$minio_ip:9000"
  export BANKSTREAM_KAFKA_TOPIC="$KAFKA_TOPIC"
  export BANKSTREAM_BRONZE_PATH="s3a://bankstream/acceptance/m5-kafka/$run_id/bronze"
  export BANKSTREAM_QUARANTINE_PATH="s3a://bankstream/acceptance/m5-kafka/$run_id/quarantine"
  export BANKSTREAM_STREAM_CHECKPOINT="s3a://bankstream/checkpoints/m5-kafka/$run_id"
  docker run --rm --network bankstream-ai_default apache/kafka:3.9.1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$kafka_bootstrap" --create --if-not-exists --topic "$KAFKA_TOPIC" --partitions 1 --replication-factor 1
  docker compose --profile jobs up -d --build --force-recreate spark
  "$PYTHON" -m bankstream.producer --count 1000 --seed 42 --malformed 3
  RESULT=""
  for attempt in $(seq 1 18); do
    sleep 5
    RESULT="$(docker compose exec -T spark /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.jars.ivySettings=/app/spark/ivysettings.xml --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 /app/spark/verify_minio.py 2>&1 | grep 'ACCEPTANCE_RESULT' || true)"
    printf '%s\n' "$RESULT"
    if echo "$RESULT" | grep -Eq 'rows=1000 unique=1000'; then
      break
    fi
  done
  echo "$RESULT" | grep -Eq 'rows=1000 unique=1000 quarantined_records=[1-9][0-9]*'
  echo 'PASS: Kubernetes Kafka + Compose Spark wrote 1,000 valid unique records to Kubernetes MinIO and quarantined malformed records'
  exit 0
fi

docker compose up -d kafka postgres minio init-minio
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic transactions --partitions 1 --replication-factor 1
docker compose --profile jobs up -d --build spark
"$PYTHON" -m bankstream.producer --count 1000 --seed 42 --malformed 3
sleep 30
verify() {
  docker compose exec -T spark /opt/spark/bin/spark-submit \
    --master 'local[2]' \
    --conf spark.jars.ivySettings=/app/spark/ivysettings.xml \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 \
    /app/spark/verify_minio.py 2>&1 | grep 'ACCEPTANCE_RESULT'
}
RESULT="$(verify)"
printf '%s\n' "$RESULT"
echo "$RESULT" | grep -Eq 'rows=1000 unique=1000 quarantined_records=[1-9][0-9]*'
echo 'PASS: 1,000 valid records, 1,000 unique transaction IDs, malformed records quarantined'
docker compose restart kafka
for _ in $(seq 1 30); do
  if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1; then
    break
  fi
  sleep 2
done
docker compose restart spark
sleep 25
"$PYTHON" -m bankstream.producer --count 1000 --seed 42
sleep 25
RESULT="$(verify)"
printf '%s\n' "$RESULT"
echo "$RESULT" | grep -Eq 'rows=1000 unique=1000 quarantined_records=[1-9][0-9]*'
echo 'PASS: after restart and replaying the same IDs, row count and uniqueness remain unchanged'
