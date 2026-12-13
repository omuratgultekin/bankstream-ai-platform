#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
PYTHON="${PYTHON:-.venv/bin/python}"
export PYTHONPATH="${PWD}/src${PYTHONPATH:+:${PYTHONPATH}}"
"$PYTHON" -c 'import boto3, kafka; print("Python acceptance dependencies ready")'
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
