#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

echo "======================================================================"
echo " Data Lakehouse Week 15 - Open-Source Reference Stack"
echo " SeaweedFS, Apache Iceberg, Project Nessie, Apache Spark, Trino, Dagster"
echo "======================================================================"

for tool in docker curl ss; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
        echo "[x] required tool not found: ${tool}" >&2
        exit 1
    fi
done
if ! docker info >/dev/null 2>&1; then
    echo "[x] Docker daemon is not reachable" >&2
    exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
    echo "[x] Docker Compose v2 or newer is required" >&2
    exit 1
fi

echo "[*] Sampling host capacity and generating runtime limits"
./scripts/detect-resources.sh
./scripts/render-config.sh

echo "[*] Removing previous project containers and volumes"
docker compose down --remove-orphans --volumes >/dev/null 2>&1 || true

for port in 3000 8080 8333 8888 19120; do
    if ss -ltnH | grep -qE "[:.]${port}[[:space:]]"; then
        echo "[x] port ${port} is already in use by another process" >&2
        exit 1
    fi
done

echo "[*] Building project images and pulling pinned service images"
docker compose build seaweedfs dagster
docker compose pull --quiet nessie trino

echo "[*] Starting SeaweedFS and bootstrapping buckets"
docker compose up -d --wait --wait-timeout 120 seaweedfs
./scripts/bootstrap-storage.sh

echo "[*] Starting Nessie, Trino, and Dagster"
docker compose up -d --wait --wait-timeout 240 nessie trino dagster

echo "[*] Materializing lakehouse assets through Dagster"
docker compose exec -T dagster dagster asset materialize --select '*' -f /workspace/lakehouse/definitions.py

echo
docker compose ps
cat <<'EOF'

Trino Web UI     : http://127.0.0.1:8080/
Dagster UI       : http://127.0.0.1:3000/
SeaweedFS Filer  : http://127.0.0.1:8888/
Nessie API       : http://127.0.0.1:19120/
SeaweedFS S3     : http://127.0.0.1:8333/

[OK] lakehouse stack is running
EOF
