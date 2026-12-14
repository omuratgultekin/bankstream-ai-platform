#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

command -v docker >/dev/null || { echo "Docker is required" >&2; exit 1; }
command -v kubectl >/dev/null || { echo "kubectl is required" >&2; exit 1; }
command -v helm >/dev/null || { echo "Helm is required (brew install helm)" >&2; exit 1; }
[[ "$(kubectl config current-context)" == "orbstack" ]] || {
  echo "Refusing to deploy: current kubectl context is not orbstack" >&2
  exit 1
}
[[ -f .env ]] || { echo "Create .env from .env.example first" >&2; exit 1; }
set -a
# .env is the project's ignored local-only credentials file.
source .env
set +a
for key in POSTGRES_PASSWORD MINIO_ROOT_USER MINIO_ROOT_PASSWORD; do
  [[ -n "${!key:-}" ]] || { echo "Missing $key in .env" >&2; exit 1; }
done

source_db="bankstream-ai-postgres-1"
source_minio="bankstream-ai-minio-1"
docker inspect "$source_db" >/dev/null 2>&1 || { echo "Compose PostgreSQL is not running; start M4 first." >&2; exit 1; }
docker inspect "$source_minio" >/dev/null 2>&1 || { echo "Compose MinIO is not running; start M4 first." >&2; exit 1; }
docker exec "$source_db" pg_isready -U bankstream -d bankstream >/dev/null
docker exec "$source_minio" mc ready local >/dev/null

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
helm upgrade --install bankstream infrastructure/kubernetes/bankstream --namespace bankstream
kubectl rollout status --namespace bankstream statefulset/bankstream-postgres --timeout=180s
kubectl rollout status --namespace bankstream statefulset/bankstream-minio --timeout=180s

postgres_ip="$(kubectl get service bankstream-postgres --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
minio_ip="$(kubectl get service bankstream-minio --namespace bankstream -o jsonpath='{.spec.clusterIP}')"
[[ "$postgres_ip" == "192.168.194.223" && "$minio_ip" == "192.168.194.222" ]] || {
  echo "Unexpected OrbStack service IPs (PostgreSQL=$postgres_ip, MinIO=$minio_ip). Review chart values before proceeding." >&2
  exit 1
}

echo "Copying the Compose Iceberg catalog into Kubernetes PostgreSQL..."
docker run --rm --network bankstream-ai_default \
  -e PGPASSWORD="$POSTGRES_PASSWORD" postgres:16.6-alpine sh -ec \
  'pg_dump -h postgres -U bankstream -d bankstream -Fc | pg_restore -h 192.168.194.223 -U bankstream -d bankstream --clean --if-exists --no-owner --no-privileges --exit-on-error'

echo "Mirroring Compose MinIO objects into Kubernetes MinIO..."
docker run --rm --network bankstream-ai_default \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
  --entrypoint /bin/sh heyvaldemar/minio-client:2025.8.13 -ec \
  'mc alias set source http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc alias set target http://192.168.194.222:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc mb --ignore-existing target/bankstream >/dev/null && mc mirror --quiet --overwrite source/bankstream target/bankstream'

catalog_tables="$(kubectl exec --namespace bankstream statefulset/bankstream-postgres -- psql -U bankstream -d bankstream -Atc "select count(*) from iceberg_tables")"
parquet_objects="$(docker run --rm --network bankstream-ai_default \
  -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD \
  --entrypoint /bin/sh heyvaldemar/minio-client:2025.8.13 -ec \
  'mc alias set target http://192.168.194.222:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc find target/bankstream --name "*.parquet" | wc -l')"
echo "M5 storage mirror ready: PostgreSQL Iceberg tables=$catalog_tables; MinIO Parquet objects=$parquet_objects"
kubectl get pods,pvc,services --namespace bankstream
