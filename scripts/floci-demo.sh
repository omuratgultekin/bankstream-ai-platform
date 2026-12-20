#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"

case "${1:-}" in
  ""|--extended) ;;
  *) echo "Usage: $0 [--extended]" >&2; exit 2 ;;
esac
(( $# <= 1 )) || { echo "Usage: $0 [--extended]" >&2; exit 2; }
command -v aws >/dev/null || { echo "AWS CLI v2 is required." >&2; exit 1; }

./scripts/floci-up.sh

# Use throwaway credentials and an explicit loopback endpoint for every request.
unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_SESSION_TOKEN AWS_SECURITY_TOKEN
export AWS_ACCESS_KEY_ID=floci AWS_SECRET_ACCESS_KEY=floci
export AWS_EC2_METADATA_DISABLED=true AWS_PAGER=""
floci_aws() {
  aws --endpoint-url http://127.0.0.1:4566 --region us-east-1 "$@"
}

sample="$(mktemp)"
download="$(mktemp)"
trap 'rm -f "$sample" "$download"' EXIT
bucket="bankstream-demo-$(date -u +%Y%m%d-%H%M%S)-$$"
PYTHONPATH=src python3 -c 'import json; from bankstream.events import generate_transactions; print(json.dumps(list(generate_transactions(25, 42))))' > "$sample"
floci_aws s3api create-bucket --bucket "$bucket" >/dev/null
floci_aws s3api put-object --bucket "$bucket" --key demo/transactions.json \
  --content-type application/json --body "$sample" >/dev/null
floci_aws s3api get-object --bucket "$bucket" --key demo/transactions.json "$download" >/dev/null
cmp "$sample" "$download"
echo "PASS: 25 synthetic transactions uploaded to Floci S3 and read back unchanged."
echo "Explorer bucket (us-east-1): $bucket"
echo "Object: demo/transactions.json"
echo "The demo object remains in Floci for inspection."

if [[ "${1:-}" == --extended ]]; then
  ./scripts/floci-msk-acceptance.sh
  ./scripts/floci-emr-acceptance.sh
fi
