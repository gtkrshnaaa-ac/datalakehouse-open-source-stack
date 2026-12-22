#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if ! docker compose ps --status running --services | grep -qx seaweedfs; then
    echo "[x] seaweedfs is not running" >&2
    exit 1
fi

docker compose exec -T seaweedfs sh -c "printf 's3.bucket.create -name landing\ns3.bucket.create -name warehouse\ns3.bucket.list\n' | /usr/bin/weed shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888" >/dev/null
echo "[OK] SeaweedFS buckets landing and warehouse are ready"
