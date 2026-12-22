#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

if ! docker info >/dev/null 2>&1; then
    echo "[x] Docker daemon is not reachable" >&2
    exit 1
fi

echo "[*] Stopping and removing project containers and volumes"
docker compose down --remove-orphans --volumes >/dev/null 2>&1 || true
if [[ "${1:-}" == "--rebuild-images" ]]; then
    docker compose build --no-cache seaweedfs dagster playwright
fi
exec ./deploy.sh
