#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/lib/orbstack.sh

command -v docker >/dev/null || { echo "Docker is required" >&2; exit 1; }
command -v kubectl >/dev/null || { echo "kubectl is required" >&2; exit 1; }
command -v helm >/dev/null || { echo "Helm is required (brew install helm)" >&2; exit 1; }
[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Refusing to deploy: current kubectl context is not orbstack" >&2
  exit 1
}
bankstream_require_orbstack_docker
[[ -f .env ]] || { echo "Create .env from .env.example first" >&2; exit 1; }
set -a
# .env is the project's ignored local-only credentials file.
source .env
set +a
for key in POSTGRES_PASSWORD MINIO_ROOT_USER MINIO_ROOT_PASSWORD; do
  [[ -n "${!key:-}" ]] || { echo "Missing $key in .env" >&2; exit 1; }
done

docker compose ps --status running --services | grep -qx postgres || { echo "Compose PostgreSQL is not running; start M4 first." >&2; exit 1; }
docker compose ps --status running --services | grep -qx minio || { echo "Compose MinIO is not running; start M4 first." >&2; exit 1; }
docker compose exec -T postgres pg_isready -U bankstream -d bankstream >/dev/null
docker compose exec -T minio mc ready local >/dev/null

secret_dir="$(mktemp -d -t bankstream-m5-secret)"
trap 'rm -rf "$secret_dir"' EXIT
umask 077
printf '%s' "$POSTGRES_PASSWORD" > "$secret_dir/postgres-password"
printf '%s' "$MINIO_ROOT_USER" > "$secret_dir/minio-root-user"
printf '%s' "$MINIO_ROOT_PASSWORD" > "$secret_dir/minio-root-password"

kubectl create namespace bankstream --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic bankstream-storage --namespace bankstream \
  --from-file=postgres-password="$secret_dir/postgres-password" \
  --from-file=minio-root-user="$secret_dir/minio-root-user" \
  --from-file=minio-root-password="$secret_dir/minio-root-password" \
  --dry-run=client -o yaml | kubectl apply -f -
kafka_node="$(bankstream_orbstack_node_ipv4)"
helm upgrade --install bankstream infrastructure/kubernetes/bankstream --namespace bankstream \
  --values infrastructure/kubernetes/bankstream/values-orbstack.yaml \
  --set-string kafka.service.advertisedHost="$kafka_node"
kubectl rollout status --namespace bankstream statefulset/bankstream-postgres --timeout=180s
kubectl rollout status --namespace bankstream statefulset/bankstream-minio --timeout=180s

postgres_ip="$(kubectl get service bankstream-postgres --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
[[ -n "$postgres_ip" && -n "$minio_ip" && -n "$kafka_node" ]] || {
  echo "Could not resolve OrbStack PostgreSQL, MinIO, or node addresses." >&2
  exit 1
}

echo "Copying the Compose Iceberg catalog into Kubernetes PostgreSQL..."
docker run --rm --network bankstream-ai_default \
  -e PGPASSWORD="$POSTGRES_PASSWORD" -e K8S_POSTGRES_HOST="$postgres_ip" \
  postgres:16.6-alpine sh -ec \
  'pg_dump -h postgres -U bankstream -d bankstream -Fc | pg_restore -h "$K8S_POSTGRES_HOST" -U bankstream -d bankstream --clean --if-exists --no-owner --no-privileges --exit-on-error'

echo "Mirroring Compose MinIO objects into Kubernetes MinIO..."
docker run --rm --network bankstream-ai_default \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD -e K8S_MINIO_ENDPOINT="http://$minio_ip:9000" \
  --entrypoint /bin/sh heyvaldemar/minio-client:2025.8.13 -ec \
  'mc alias set source http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc alias set target "$K8S_MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc mb --ignore-existing target/bankstream >/dev/null && mc mirror --quiet --overwrite source/bankstream target/bankstream'

catalog_tables="$(kubectl exec --namespace bankstream statefulset/bankstream-postgres -- psql -U bankstream -d bankstream -Atc "select count(*) from iceberg_tables")"
parquet_objects="$(docker run --rm --network bankstream-ai_default \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD -e K8S_MINIO_ENDPOINT="http://$minio_ip:9000" \
  --entrypoint /bin/sh heyvaldemar/minio-client:2025.8.13 -ec \
  'mc alias set target "$K8S_MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc find target/bankstream --name "*.parquet" | wc -l')"
echo "M5 storage mirror ready: PostgreSQL Iceberg tables=$catalog_tables; MinIO Parquet objects=$parquet_objects"
kubectl get pods,pvc,services --namespace bankstream
