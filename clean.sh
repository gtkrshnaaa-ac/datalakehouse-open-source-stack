#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${ROOT_DIR}"

force=false
if [[ "${1:-}" == "--force" ]]; then
    force=true
elif [[ -n "${1:-}" ]]; then
    echo "usage: ./clean.sh [--force]" >&2
    exit 1
fi

if ! docker info >/dev/null 2>&1; then
    echo "[x] Docker daemon is not reachable" >&2
    exit 1
fi

if [[ "${force}" != true ]]; then
    read -r -p "Remove project containers, networks, volumes, and local images? [y/N] " answer
    if [[ ! "${answer}" =~ ^[Yy]$ ]]; then
        echo "aborted"
        exit 0
    fi
fi

echo "[*] Removing project containers, networks, volumes, local images, and build cache"
docker compose --profile tools down --remove-orphans --volumes --rmi local >/dev/null 2>&1 || true
docker builder prune -af >/dev/null 2>&1 || true

echo "[*] Removing generated runtime configuration and credentials"
rm -rf runtime .env

residue="$(docker ps -a --format '{{.Names}}' | grep -E '^dlh15-' || true)"
volumes="$(docker volume ls --format '{{.Name}}' | grep -E '^dlh15-' || true)"
networks="$(docker network ls --format '{{.Name}}' | grep -E '^dlh15-' || true)"
images="$(docker images --format '{{.Repository}}:{{.Tag}}' | grep -E '^dlh15-' || true)"
if [[ -n "${residue}${volumes}${networks}${images}" ]]; then
    echo "[x] residue detected after cleanup:" >&2
    printf 'containers: %s\nvolumes: %s\nnetworks: %s\nimages: %s\n' "${residue}" "${volumes}" "${networks}" "${images}" >&2
    exit 1
fi

echo "[OK] project resources removed; no dlh15 containers, volumes, networks, or images remain"
