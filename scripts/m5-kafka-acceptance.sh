#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/orbstack.sh
bankstream_require_orbstack_docker
PYTHON="${PYTHON:-.venv/bin/python}"

[[ "$(kubectl config current-context 2>/dev/null || true)" == "orbstack" ]] || {
  echo "Spark on Kubernetes acceptance requires the OrbStack context" >&2
  exit 1
}
kubectl rollout status --namespace bankstream deployment/bankstream-spark-streaming --timeout=300s
bankstream_build_kubernetes_spark_image
kafka_node="$(bankstream_orbstack_node_ipv4)"
kafka_port="$(kubectl get service bankstream-kafka-external --namespace bankstream -o jsonpath='{.spec.ports[0].nodePort}')"
run_id="$(date -u +%Y%m%d-%H%M%S)"
topic="bankstream_spark_acceptance_${run_id//-/_}"
job_prefix="bankstream-spark-acceptance-$run_id"
first_job="$job_prefix-first"
restart_job="$job_prefix-restart"
bootstrap="$kafka_node:$kafka_port"
bronze="s3a://bankstream/acceptance/spark-k8s/$run_id/bronze"
quarantine="s3a://bankstream/acceptance/spark-k8s/$run_id/quarantine"
checkpoint="s3a://bankstream/checkpoints/spark-k8s-acceptance/$run_id"

cleanup() {
  kubectl delete job "$first_job" "$restart_job" --namespace bankstream --ignore-not-found --wait=false >/dev/null 2>&1 || true
  docker run --rm --network bankstream-ai_default apache/kafka:3.9.1 \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$bootstrap" --delete --topic "$topic" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run --rm --network bankstream-ai_default apache/kafka:3.9.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$bootstrap" \
  --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
KAFKA_BOOTSTRAP_SERVERS="$bootstrap" KAFKA_TOPIC="$topic" PYTHONPATH=src \
  "$PYTHON" -m bankstream.producer --count 1000 --seed 42 --malformed 3

create_spark_job() {
  local job_name="$1"
  local verify_after="$2"
  local command="/opt/spark/bin/spark-submit --master 'local[2]' --conf spark.jars.ivySettings=/app/spark/ivysettings.xml --conf spark.jars.ivy=/opt/spark/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 /app/spark/stream_to_minio.py"
  if [[ "$verify_after" == "true" ]]; then
    command="$command && /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.jars.ivySettings=/app/spark/ivysettings.xml --conf spark.jars.ivy=/opt/spark/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 /app/spark/verify_minio.py"
  fi

  kubectl apply --namespace bankstream -f - <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: $job_name
spec:
  backoffLimit: 0
  activeDeadlineSeconds: 360
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: spark-acceptance
          image: bankstream-ai-spark:local
          imagePullPolicy: Never
          command: ["/bin/bash", "-lc"]
          args: ["$command"]
          env:
            - {name: BANKSTREAM_STREAMING_TRIGGER, value: available-now}
            - {name: KAFKA_BOOTSTRAP_SERVERS, value: "$kafka_node:$kafka_port"}
            - {name: KAFKA_TOPIC, value: "$topic"}
            - {name: BANKSTREAM_BRONZE_PATH, value: "$bronze"}
            - {name: BANKSTREAM_QUARANTINE_PATH, value: "$quarantine"}
            - {name: BANKSTREAM_STREAM_CHECKPOINT, value: "$checkpoint"}
            - {name: S3_ENDPOINT, value: http://bankstream-minio:9000}
            - name: MINIO_ROOT_USER
              valueFrom: {secretKeyRef: {name: bankstream-storage, key: minio-root-user}}
            - name: MINIO_ROOT_PASSWORD
              valueFrom: {secretKeyRef: {name: bankstream-storage, key: minio-root-password}}
          resources:
            requests: {cpu: 500m, memory: 1Gi}
            limits: {cpu: "2", memory: 2Gi}
EOF
}

create_spark_job "$first_job" false
if ! kubectl wait --namespace bankstream --for=condition=Complete "job/$first_job" --timeout=360s; then
  kubectl logs --namespace bankstream "job/$first_job" || true
  exit 1
fi
echo "PASS: first Spark pod completed; starting a fresh pod with the same Kafka topic and MinIO checkpoint."

create_spark_job "$restart_job" true
if ! kubectl wait --namespace bankstream --for=condition=Complete "job/$restart_job" --timeout=360s; then
  kubectl logs --namespace bankstream "job/$restart_job" || true
  exit 1
fi
result="$(kubectl logs --namespace bankstream "job/$restart_job")"
printf '%s\n' "$result" | grep 'ACCEPTANCE_RESULT'
echo "$result" | grep -Eq 'rows=1000 unique=1000 quarantined_records=3'
echo 'PASS: Kubernetes Spark resumed from the persisted checkpoint in a fresh pod; Bronze has 1,000 unique events and quarantine has exactly 3 malformed records'
