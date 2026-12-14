#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export BANKSTREAM_USE_K8S_KAFKA=1
exec ./scripts/acceptance.sh
