#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="$ROOT_DIR/infrastructure/terraform/aws"
cd "$ROOT_DIR"

echo "BankStream AWS offline preflight (no AWS CLI calls, no plan, no apply)"

required_files=(
  "src/bankstream/kafka_auth.py"
  "spark/kafka_config.py"
  "lakehouse/s3_config.py"
  "infrastructure/terraform/aws/main.tf"
  "infrastructure/terraform/aws/dependencies/pom.xml"
  "infrastructure/terraform/aws/versions.tf"
  "infrastructure/terraform/aws/variables.tf"
  "infrastructure/terraform/aws/outputs.tf"
  "scripts/package-emr-dependencies.sh"
)
for path in "${required_files[@]}"; do
  [[ -f "$path" ]] || { echo "FAIL missing $path" >&2; exit 1; }
done
echo "PASS required AWS configuration files exist"

PYTHONPATH=src:spark:lakehouse python3 - <<'PY'
from bankstream.kafka_auth import producer_auth_config
from kafka_config import kafka_source_options
from s3_config import s3a_options

assert producer_auth_config(mode="plaintext") == {}
assert kafka_source_options({"KAFKA_AUTH_MODE": "plaintext"}) == {}
assert "fs.s3a.endpoint" in s3a_options({"S3_AUTH_MODE": "minio"})
floci = s3a_options({"S3_AUTH_MODE": "floci", "FLOCI_S3_REGION": "eu-west-2"})
assert floci["fs.s3a.endpoint"] == "http://host.docker.internal:4566"
assert floci["fs.s3a.endpoint.region"] == "eu-west-2"
aws_s3 = s3a_options({"S3_AUTH_MODE": "aws", "AWS_REGION": "eu-west-2"})
assert "fs.s3a.endpoint" not in aws_s3
assert aws_s3["fs.s3a.path.style.access"] == "false"
local_emr_s3 = s3a_options({
    "S3_AUTH_MODE": "aws",
    "S3_ENDPOINT": "http://bankstream-floci-emr:4566",
    "AWS_REGION": "us-east-1",
})
assert local_emr_s3["fs.s3a.endpoint"] == "http://bankstream-floci-emr:4566"
assert local_emr_s3["fs.s3a.path.style.access"] == "true"
assert local_emr_s3["fs.s3a.connection.ssl.enabled"] == "false"
assert kafka_source_options({"KAFKA_AUTH_MODE": "iam"})["kafka.sasl.mechanism"] == "AWS_MSK_IAM"
try:
    producer_auth_config(mode="iam", region="eu-west-2")
except RuntimeError as error:
    # Optional signer dependencies may be absent on a local-only installation.
    if "requirements-aws.txt" not in str(error):
        raise
print("PASS local defaults and AWS auth mode configuration")
PY

python3 -m compileall -q src/bankstream spark lakehouse
echo "PASS Python compileall"

bash -n scripts/package-emr-dependencies.sh
python3 - <<'PY'
import xml.etree.ElementTree as ET
ET.parse("infrastructure/terraform/aws/dependencies/pom.xml")
print("PASS EMR Maven dependency descriptor")
PY

EMR_BUNDLE_DIR=".artifacts/emr-serverless/emr-7.10.0"
if [[ -d "$EMR_BUNDLE_DIR" ]]; then
  (cd "$EMR_BUNDLE_DIR" && shasum -a 256 -c SHA256SUMS >/dev/null)
  jar tf "$EMR_BUNDLE_DIR/jars/spark-sql-kafka-0-10_2.12-3.5.5.jar" \
    | grep -q '^org/apache/spark/sql/kafka010/KafkaSourceProvider.class$'
  echo "PASS staged EMR JAR checksums"
fi

git diff --check
echo "PASS git diff --check"

if command -v terraform >/dev/null 2>&1; then
  terraform -chdir="$TF_DIR" fmt -check -recursive
  echo "PASS Terraform formatting"
  if [[ -d "$TF_DIR/.terraform" ]]; then
    terraform -chdir="$TF_DIR" validate
    echo "PASS Terraform validate (local provider cache only)"
  else
    echo "SKIP terraform validate: providers are not initialized; run terraform init when ready"
  fi
else
  echo "SKIP Terraform fmt/validate: terraform is not installed"
fi

echo "Completed. This script does not read AWS credentials or call AWS APIs."
