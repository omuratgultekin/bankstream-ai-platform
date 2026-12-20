#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export DOCKER_CONTEXT="${DOCKER_CONTEXT:-orbstack}"
seed="${1:?Usage: ./scripts/risk-recovery-check.sh <history-seed> <unused-index>}"
index="${2:?Provide an unused history index}"
[[ "$seed" =~ ^[0-9]+$ && "$index" =~ ^[0-9]+$ ]] || { echo "Use non-negative integers" >&2; exit 1; }
tx="$(python3 - "$seed" "$index" <<'PY'
import sys, uuid
print(uuid.uuid5(uuid.NAMESPACE_URL, f"bankstream-history-{sys.argv[1]}-{sys.argv[2]}"))
PY
)"
count_score() {
  docker compose --profile m2 --profile m4 --profile risk-stream exec -T -e "TX_ID=$tx" risk-stream \
    python -c 'import os,sqlite3; c=sqlite3.connect("/stream-state/risk.sqlite"); print(c.execute("SELECT count(*) FROM scores WHERE transaction_id=?", (os.environ["TX_ID"],)).fetchone()[0])'
}
if [[ "$(count_score)" != 0 ]]; then echo "Choose an unused index" >&2; exit 1; fi
publish() {
  PYTHONPATH=src .venv/bin/python -m bankstream.producer --profile history --seed "$seed" --start-id "$index" --count 1
}
publish
for _ in $(seq 1 60); do
  [[ "$(count_score)" == 1 ]] && break
  sleep 2
done
[[ "$(count_score)" == 1 ]] || { echo "Initial score timed out" >&2; exit 1; }
docker compose --profile m2 --profile m4 --profile risk-stream restart risk-stream
publish
for _ in $(seq 1 60); do
  lag="$(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group bankstream-risk-v1 --describe 2>/dev/null | awk '$1=="bankstream-risk-v1" {sum+=$6; n++} END {if(n) print sum}')"
  [[ "$lag" == 0 ]] && break
  sleep 2
done
[[ "$lag" == 0 && "$(count_score)" == 1 ]] || { echo "Replay verification failed" >&2; exit 1; }
echo "PASS restart and duplicate replay: one durable score, Kafka lag zero"
