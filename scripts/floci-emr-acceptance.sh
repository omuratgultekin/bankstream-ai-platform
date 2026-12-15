#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

floci_container="bankstream-floci-emr"
floci_port="${BANKSTREAM_FLOCI_EMR_PORT:-4568}"
floci_image="${BANKSTREAM_FLOCI_IMAGE:-floci/floci:latest}"
network="${BANKSTREAM_FLOCI_EMR_NETWORK:-bankstream-ai_default}"
endpoint="http://127.0.0.1:$floci_port"
run_id="${BANKSTREAM_FLOCI_RUN_ID:-$(date -u +%Y%m%d-%H%M%S)-$$}"
safe_id="${run_id//[^a-zA-Z0-9-]/-}"
app_name="bankstream-emr-$safe_id"
bucket="bankstream-emr-$run_id"
release="${EMR_RELEASE_LABEL:-emr-7.10.0}"
temp_dir="$(mktemp -d)"
app_id=""
job_ids=()
created_bucket=0

command -v aws >/dev/null || { echo "AWS CLI v2 is required." >&2; exit 1; }
command -v zip >/dev/null || { echo "zip is required to stage the lakehouse Python package." >&2; exit 1; }
[[ "$(docker context show)" == "$DOCKER_CONTEXT" ]] || { echo "Docker context must be $DOCKER_CONTEXT." >&2; exit 1; }
docker network inspect "$network" >/dev/null || { echo "Docker network not found: $network" >&2; exit 1; }
if docker container inspect "$floci_container" >/dev/null 2>&1; then
  echo "Refusing to reuse existing container $floci_container." >&2; exit 1
fi

export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci AWS_DEFAULT_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
cleanup() {
  status=$?
  set +e
  if [[ -n "$app_id" ]]; then
    for job_id in "${job_ids[@]}"; do
      state="$(aws --endpoint-url="$endpoint" emr-serverless get-job-run \
        --application-id "$app_id" --job-run-id "$job_id" --query 'jobRun.state' --output text 2>/dev/null || true)"
      if [[ "$state" == RUNNING || "$state" == SCHEDULED || "$state" == PENDING ]]; then
        aws --endpoint-url="$endpoint" emr-serverless cancel-job-run \
          --application-id "$app_id" --job-run-id "$job_id" >/dev/null 2>&1
      fi
    done
    aws --endpoint-url="$endpoint" emr-serverless stop-application --application-id "$app_id" >/dev/null 2>&1
    aws --endpoint-url="$endpoint" emr-serverless delete-application --application-id "$app_id" >/dev/null 2>&1
    for job_id in "${job_ids[@]}"; do
      docker volume rm "floci-aws-emr-serverless-$job_id-history" >/dev/null 2>&1 || true
    done
  fi
  if (( created_bucket )); then
    aws --endpoint-url="$endpoint" s3 rm "s3://$bucket/" --recursive >/dev/null 2>&1
    aws --endpoint-url="$endpoint" s3api delete-bucket --bucket "$bucket" >/dev/null 2>&1
  fi
  docker rm -f "$floci_container" >/dev/null 2>&1
  rm -rf "$temp_dir"
  exit "$status"
}
trap cleanup EXIT INT TERM

docker run -d --name "$floci_container" --network "$network" \
  -p "127.0.0.1:$floci_port:4566" \
  -e FLOCI_SERVICES_EMRSERVERLESS_RUNNER_MODE=docker \
  -e FLOCI_SERVICES_EMRSERVERLESS_DOCKER_NETWORK="$network" \
  -e FLOCI_SERVICES_EMRSERVERLESS_HONOUR_ARCHITECTURES=true \
  -e FLOCI_DOCKER_IMAGE_PULL_TIMEOUT_SECONDS="${FLOCI_DOCKER_IMAGE_PULL_TIMEOUT_SECONDS:-1800}" \
  -v /var/run/docker.sock:/var/run/docker.sock \
  "$floci_image" >/dev/null
echo "Waiting for disposable Floci EMR runner at $endpoint ..."
for _ in $(seq 1 60); do
  curl --silent --fail "$endpoint/_floci/health" >/dev/null && break
  sleep 2
done
curl --fail --silent "$endpoint/_floci/health" >/dev/null

aws --endpoint-url="$endpoint" s3api create-bucket --bucket "$bucket" >/dev/null
created_bucket=1
PYTHONPATH=src .venv/bin/python - "$temp_dir/events.json" <<'PY'
import json, sys
from bankstream.events import generate_transactions
with open(sys.argv[1], "w", encoding="utf-8") as stream:
    for event in generate_transactions(25, seed=7751):
        stream.write(json.dumps(event) + "\n")
PY
aws --endpoint-url="$endpoint" s3 cp "$temp_dir/events.json" "s3://$bucket/input/events.json" >/dev/null
aws --endpoint-url="$endpoint" s3 cp spark/floci_emr_seed_bronze.py "s3://$bucket/code/floci_emr_seed_bronze.py" >/dev/null
aws --endpoint-url="$endpoint" s3 cp scripts/floci_emr_lakehouse_entrypoint.py \
  "s3://$bucket/code/floci_emr_lakehouse_entrypoint.py" >/dev/null
zip -qr "$temp_dir/lakehouse.zip" lakehouse
aws --endpoint-url="$endpoint" s3 cp "$temp_dir/lakehouse.zip" "s3://$bucket/code/lakehouse.zip" >/dev/null

app_id="$(aws --endpoint-url="$endpoint" emr-serverless create-application \
  --name "$app_name" --release-label "$release" --type SPARK --architecture ARM64 \
  --maximum-capacity '{"cpu":"2 vCPU","memory":"4 GB","disk":"20 GB"}' \
  --query applicationId --output text)"
echo "Created disposable EMR Serverless application $app_id ($release, ARM64)."

log_uri="s3://$bucket/logs"
role_arn="arn:aws:iam::000000000000:role/BankStreamFlociEmrAcceptance"
start_job() {
  local name="$1" entry="$2" args_json="$3" params="$4"
  local job_driver_file="$temp_dir/job-driver.json"
  local overrides_file="$temp_dir/overrides.json"
  printf '{"sparkSubmit":{"entryPoint":"%s","entryPointArguments":%s,"sparkSubmitParameters":"%s"}}\n' \
    "$entry" "$args_json" "$params" >"$job_driver_file"
  printf '{"monitoringConfiguration":{"s3MonitoringConfiguration":{"logUri":"%s"}}}\n' \
    "$log_uri" >"$overrides_file"
  aws --endpoint-url="$endpoint" emr-serverless start-job-run \
    --application-id "$app_id" --execution-role-arn "$role_arn" --name "$name" \
    --mode BATCH --execution-timeout-minutes 60 \
    --job-driver "file://$job_driver_file" \
    --configuration-overrides "file://$overrides_file" \
    --query jobRunId --output text
}

wait_job() {
  local job_id="$1" state="" deadline=$((SECONDS + 900))
  while (( SECONDS < deadline )); do
    state="$(aws --endpoint-url="$endpoint" emr-serverless get-job-run \
      --application-id "$app_id" --job-run-id "$job_id" \
      --query 'jobRun.state' --output text 2>/dev/null || true)"
    case "$state" in
      SUCCESS) echo "EMR job $job_id completed successfully."; return 0 ;;
      FAILED|CANCELLED)
        aws --endpoint-url="$endpoint" emr-serverless get-job-run \
          --application-id "$app_id" --job-run-id "$job_id" --output json >&2 || true
        for stream in stdout stderr; do
          key="applications/$app_id/jobs/$job_id/SPARK_DRIVER/$stream.gz"
          if aws --endpoint-url="$endpoint" s3 cp "s3://$bucket/logs/$key" \
            "$temp_dir/$job_id-$stream.gz" >/dev/null 2>&1; then
            echo "--- EMR $stream ($job_id) ---" >&2
            gzip -cd "$temp_dir/$job_id-$stream.gz" >"$temp_dir/$job_id-$stream.log" || true
            grep -E 'ERROR|Exception|UnknownHost|Caused by:|failed|Failed|endpoint' \
              "$temp_dir/$job_id-$stream.log" | tail -n 60 >&2 || true
          fi
        done
        echo "EMR job $job_id ended in $state." >&2; return 1 ;;
    esac
    sleep 3
  done
  echo "Timed out waiting for EMR job $job_id (last state=$state)." >&2
  return 1
}

seed_params="--conf spark.hadoop.fs.s3a.endpoint=http://$floci_container:4566 --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 --conf spark.hadoop.fs.s3a.access.key=floci --conf spark.hadoop.fs.s3a.secret.key=floci --conf spark.hadoop.fs.s3a.path.style.access=true --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
seed_args="[\"s3a://$bucket/input/events.json\",\"s3a://$bucket/bronze\"]"
seed_job="$(start_job bankstream-seed-bronze "s3://$bucket/code/floci_emr_seed_bronze.py" "$seed_args" "$seed_params")"
job_ids+=("$seed_job")
echo "Started EMR seed job $seed_job. First run downloads the EMR Spark runtime image (several GB)."
wait_job "$seed_job"

transform_params="--py-files s3://$bucket/code/lakehouse.zip --conf spark.emr-serverless.driverEnv.S3_AUTH_MODE=aws --conf spark.emr-serverless.driverEnv.S3_ENDPOINT=http://$floci_container:4566 --conf spark.emr-serverless.driverEnv.AWS_REGION=us-east-1 --conf spark.emr-serverless.driverEnv.BANKSTREAM_BRONZE_PATH=s3a://$bucket/bronze --conf spark.emr-serverless.driverEnv.BANKSTREAM_WAREHOUSE=s3://$bucket/warehouse --conf spark.hadoop.fs.s3a.endpoint=http://$floci_container:4566 --conf spark.hadoop.fs.s3a.endpoint.region=us-east-1 --conf spark.hadoop.fs.s3a.access.key=floci --conf spark.hadoop.fs.s3a.secret.key=floci --conf spark.hadoop.fs.s3a.path.style.access=true --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider --conf spark.sql.catalog.iceberg.glue.endpoint=http://$floci_container:4566 --conf spark.sql.catalog.iceberg.s3.endpoint=http://$floci_container:4566 --conf spark.sql.catalog.iceberg.s3.path-style-access=true --conf spark.sql.catalog.iceberg.s3.access-key-id=floci --conf spark.sql.catalog.iceberg.s3.secret-access-key=floci"
transform_job="$(start_job bankstream-lakehouse-batch \
  "s3://$bucket/code/floci_emr_lakehouse_entrypoint.py" '[]' "$transform_params")"
job_ids+=("$transform_job")
echo "Started BankStream Bronze -> Iceberg batch job $transform_job."
wait_job "$transform_job"

stdout_key="applications/$app_id/jobs/$transform_job/SPARK_DRIVER/stdout.gz"
stderr_key="applications/$app_id/jobs/$transform_job/SPARK_DRIVER/stderr.gz"
if ! aws --endpoint-url="$endpoint" s3 cp "s3://$bucket/logs/$stdout_key" "$temp_dir/stdout.gz" >/dev/null 2>&1; then
  aws --endpoint-url="$endpoint" s3 cp "s3://$bucket/logs/$stderr_key" "$temp_dir/stderr.gz" >/dev/null 2>&1 || true
  [[ -s "$temp_dir/stderr.gz" ]] && gzip -cd "$temp_dir/stderr.gz" | tail -n 100 >&2 || true
  echo "EMR job succeeded but its Spark result log was not found at the expected Floci log URI." >&2
  exit 1
fi
gzip -cd "$temp_dir/stdout.gz" | tee "$temp_dir/transform.log"
grep -Eq "M2_QUALITY_RESULT .*'bronze_rows': 25.*'silver_rows': 25" "$temp_dir/transform.log"
echo "PASS: Floci EMR Serverless Docker runner executed BankStream Spark Bronze -> Iceberg Silver/Gold on its real EMR runtime image."
echo "PASS: Observed 25 Bronze/Silver rows; temporary application, jobs, Floci, S3, and Glue state will be removed."
