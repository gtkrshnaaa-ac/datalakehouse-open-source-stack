#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

echo "======================================================================"
echo " Data Lakehouse Week 15 - Verification Suite"
echo "======================================================================"

if ! docker info >/dev/null 2>&1; then
    echo "[x] Docker daemon is not reachable" >&2
    exit 1
fi

if [[ ! -f .env ]] || ! docker compose ps --status running --services | grep -qx dagster; then
    echo "[!] stack is not running, deploying first"
    ./deploy.sh
fi

for service in seaweedfs nessie trino dagster; do
    if ! docker compose ps --status running --services | grep -qx "${service}"; then
        echo "[x] required service is not running: ${service}" >&2
        exit 1
    fi
done

echo "[*] Re-materializing assets to prove pipeline idempotency"
docker compose exec -T dagster dagster asset materialize --select '*' -f /workspace/lakehouse/definitions.py >/dev/null

echo "[*] Collecting live lakehouse evidence"
docker compose exec -T dagster python3 -m lakehouse.evidence

echo "[*] Running independent verification suite"
docker compose exec -T dagster python3 /workspace/tests/verify.py

echo "[*] Building Playwright evidence image when missing"
if ! docker image inspect dlh15-playwright:1.65.2 >/dev/null 2>&1; then
    docker compose build playwright
fi

echo "[*] Capturing browser screenshots"
docker compose --profile tools run --rm --no-deps playwright node /workspace/tests/capture-evidence.mjs

echo "[*] Validating screenshot dimensions, sizes, and manifest"
docker compose --profile tools run --rm --no-deps playwright node /workspace/tests/verify-screenshots.mjs

echo
echo "[OK] verification complete"
echo "Report      : docs/evidence/verification.md"
echo "Screenshots : docs/evidence/screenshots.md"
