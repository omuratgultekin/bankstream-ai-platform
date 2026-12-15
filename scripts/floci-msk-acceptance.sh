#!/usr/bin/env bash
set -euo pipefail

# Isolated MSK + Spark streaming acceptance using a disposable Floci instance.
# Does not modify the project's Compose Kafka or the existing Floci container.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

floci_container="bankstream-floci-msk"
floci_image="${BANKSTREAM_FLOCI_IMAGE:-floci/floci:latest}"
floci_port="${BANKSTREAM_FLOCI_MSK_PORT:-4567}"
network="${BANKSTREAM_FLOCI_MSK_NETWORK:-bankstream-ai_default}"
endpoint="http://127.0.0.1:$floci_port"
run_id="${BANKSTREAM_FLOCI_RUN_ID:-$(date -u +%Y%m%d-%H%M%S)-$$}"
cluster="bankstream-msk-${run_id//[^a-zA-Z0-9-]/-}"
topic="bankstream_msk_${run_id//-/_}"
bucket="bankstream-msk-${run_id}"
root_path="acceptance/$run_id"
bronze="s3a://$bucket/$root_path/bronze"
quarantine="s3a://$bucket/$root_path/quarantine"
checkpoint="s3a://$bucket/$root_path/checkpoint"
spark_log="$(mktemp)"
verify_log="$(mktemp)"
cluster_arn=""
created_bucket=0
created_topic=0

command -v aws >/dev/null || { echo "AWS CLI v2 is required." >&2; exit 1; }
[[ "$(docker context show)" == "$DOCKER_CONTEXT" ]] || { echo "Docker context must be $DOCKER_CONTEXT." >&2; exit 1; }
docker network inspect "$network" >/dev/null || { echo "Docker network not found: $network" >&2; exit 1; }
docker image inspect bankstream-ai-spark:local >/dev/null || {
  echo "Build the Spark image first: docker compose --profile jobs build spark" >&2; exit 1;
}
if docker container inspect "$floci_container" >/dev/null 2>&1; then
  echo "Refusing to reuse existing container $floci_container." >&2; exit 1
fi

export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""

cleanup() {
  status=$?
  set +e
  if (( created_topic )); then
    docker run --rm --network "$network" apache/kafka:3.9.1 \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${broker_internal:-127.0.0.1:1}" \
      --delete --topic "$topic" >/dev/null 2>&1
  fi
  if [[ -n "$cluster_arn" ]]; then
    aws --endpoint-url="$endpoint" kafka delete-cluster --cluster-arn "$cluster_arn" >/dev/null 2>&1
  fi
  if (( created_bucket )); then
    aws --endpoint-url="$endpoint" s3 rm "s3://$bucket/" --recursive >/dev/null 2>&1
    aws --endpoint-url="$endpoint" s3api delete-bucket --bucket "$bucket" >/dev/null 2>&1
  fi
  if docker container inspect "$floci_container" >/dev/null 2>&1; then
    docker rm -f "$floci_container" >/dev/null 2>&1
  fi
  rm -f "$spark_log" "$verify_log"
  exit "$status"
}
trap cleanup EXIT INT TERM

docker run -d --name "$floci_container" --network "$network" \
  -p "127.0.0.1:$floci_port:4566" \
  -e FLOCI_SERVICES_MSK_BOOTSTRAP_HOSTNAME=localhost \
  -e FLOCI_SERVICES_MSK_KAFKA_HOST_PORT_BASE=9400 \
  -e FLOCI_SERVICES_MSK_KAFKA_HOST_PORT_MAX=9499 \
  -e FLOCI_STORAGE_MODE=memory \
  -v /var/run/docker.sock:/var/run/docker.sock \
  "$floci_image" >/dev/null

echo "Waiting for disposable Floci at $endpoint ..."
for _ in $(seq 1 60); do
  curl --silent --fail "$endpoint/_floci/health" >/dev/null && break
  sleep 2
done
curl --fail --silent "$endpoint/_floci/health" >/dev/null

cluster_arn="$(aws --endpoint-url="$endpoint" kafka create-cluster \
  --cluster-name "$cluster" --kafka-version 3.6.1 --number-of-broker-nodes 1 \
  --broker-node-group-info '{"InstanceType":"kafka.m5.large","ClientSubnets":["subnet-1"]}' \
  --query ClusterArn --output text)"
echo "Created disposable cluster: $cluster"

state=""
for _ in $(seq 1 90); do
  state="$(aws --endpoint-url="$endpoint" kafka describe-cluster --cluster-arn "$cluster_arn" \
    --query 'ClusterInfo.State' --output text 2>/dev/null || true)"
  [[ "$state" == ACTIVE ]] && break
  [[ "$state" == FAILED ]] && { echo "Floci MSK cluster entered FAILED." >&2; exit 1; }
  sleep 2
done
[[ "$state" == ACTIVE ]] || { echo "Cluster did not become ACTIVE (state=$state)." >&2; exit 1; }

brokers="$(aws --endpoint-url="$endpoint" kafka get-bootstrap-brokers --cluster-arn "$cluster_arn" \
  --query BootstrapBrokerString --output text)"
broker_internal="${brokers%%,*}"
broker_host="${brokers#*,}"
[[ "$broker_host" == "$brokers" ]] && { echo "Expected host and internal broker listeners; got: $brokers" >&2; exit 1; }
echo "MSK listeners: internal=$broker_internal host=$broker_host"

docker run --rm --network "$network" apache/kafka:3.9.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$broker_internal" \
  --create --topic "$topic" --partitions 1 --replication-factor 1 >/dev/null
created_topic=1
PYTHONPATH=src KAFKA_BOOTSTRAP_SERVERS="$broker_host" KAFKA_TOPIC="$topic" \
  .venv/bin/python -m bankstream.producer --count 25 --seed 2718 --malformed 3

aws --endpoint-url="$endpoint" s3api create-bucket --bucket "$bucket" >/dev/null
created_bucket=1

spark_submit=(/opt/spark/bin/spark-submit --master 'local[2]'
  --conf spark.jars.ivySettings=/app/spark/ivysettings.xml
  --conf spark.jars.ivy=/opt/spark/.ivy2
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4)

if ! docker run --rm --network "$network" \
  -e BANKSTREAM_STREAMING_TRIGGER=available-now \
  -e KAFKA_BOOTSTRAP_SERVERS="$broker_internal" -e KAFKA_TOPIC="$topic" \
  -e S3_AUTH_MODE=floci -e S3_ENDPOINT="http://$floci_container:4566" \
  -e FLOCI_ACCESS_KEY_ID=floci -e FLOCI_SECRET_ACCESS_KEY=floci \
  -e FLOCI_S3_REGION=us-east-1 -e AWS_REGION=us-east-1 -e AWS_DEFAULT_REGION=us-east-1 \
  -e BANKSTREAM_BRONZE_PATH="$bronze" -e BANKSTREAM_QUARANTINE_PATH="$quarantine" \
  -e BANKSTREAM_STREAM_CHECKPOINT="$checkpoint" \
  -v "$ROOT/lakehouse/s3_config.py:/app/spark/s3_config.py:ro" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/stream_to_minio.py >"$spark_log" 2>&1; then
  tail -n 100 "$spark_log" >&2; exit 1
fi

if ! docker run --rm --network "$network" \
  -e S3_AUTH_MODE=floci -e S3_ENDPOINT="http://$floci_container:4566" \
  -e FLOCI_ACCESS_KEY_ID=floci -e FLOCI_SECRET_ACCESS_KEY=floci \
  -e FLOCI_S3_REGION=us-east-1 -e AWS_REGION=us-east-1 -e AWS_DEFAULT_REGION=us-east-1 \
  -e BANKSTREAM_BRONZE_PATH="$bronze" -e BANKSTREAM_QUARANTINE_PATH="$quarantine" \
  -v "$ROOT/lakehouse/s3_config.py:/app/spark/s3_config.py:ro" \
  bankstream-ai-spark:local "${spark_submit[@]}" /app/spark/verify_minio.py >"$verify_log" 2>&1; then
  tail -n 100 "$verify_log" >&2; exit 1
fi
result="$(grep 'ACCEPTANCE_RESULT' "$verify_log")"
echo "$result"
echo "$result" | grep -Eq 'rows=25 unique=25 quarantined_records=3'
echo "PASS: BankStream producer -> Floci MSK/Redpanda -> Spark -> Floci S3."
