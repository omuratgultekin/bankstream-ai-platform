#!/usr/bin/env bash
set -euo pipefail

endpoint="http://127.0.0.1:4566"
if ! command -v aws >/dev/null 2>&1; then
  echo "AWS CLI v2 is required for this check. Install it with: brew install awscli" >&2
  exit 1
fi
if ! curl --silent --fail "$endpoint/_floci/health" >/dev/null; then
  echo "Floci is not healthy at $endpoint. Start it with ./scripts/floci-up.sh" >&2
  exit 1
fi

# These throwaway credentials and the fixed local endpoint prevent use of a real AWS profile.
export AWS_ACCESS_KEY_ID=floci
export AWS_SECRET_ACCESS_KEY=floci
export AWS_DEFAULT_REGION=eu-west-2
export AWS_EC2_METADATA_DISABLED=true
export AWS_PAGER=""

suffix="$(date +%s)-$$"
bucket="bankstream-floci-smoke-$suffix"
tmp_dir="$(mktemp -d)"
cleanup() {
  aws --endpoint-url "$endpoint" s3api delete-object --bucket "$bucket" --key smoke.json >/dev/null 2>&1 || true
  aws --endpoint-url "$endpoint" s3api delete-bucket --bucket "$bucket" >/dev/null 2>&1 || true
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

printf '{"project":"BankStream AI","check":"Floci S3 smoke test"}\n' > "$tmp_dir/source.json"
aws --endpoint-url "$endpoint" s3api create-bucket \
  --bucket "$bucket" \
  --create-bucket-configuration LocationConstraint="$AWS_DEFAULT_REGION" >/dev/null
aws --endpoint-url "$endpoint" s3api put-object \
  --bucket "$bucket" --key smoke.json --body "$tmp_dir/source.json" >/dev/null
aws --endpoint-url "$endpoint" s3api get-object \
  --bucket "$bucket" --key smoke.json "$tmp_dir/download.json" >/dev/null
cmp "$tmp_dir/source.json" "$tmp_dir/download.json"

echo "PASS: Floci health endpoint and local S3 create/put/get/delete round-trip."
echo "Endpoint: $endpoint (no AWS account or credentials used)"
