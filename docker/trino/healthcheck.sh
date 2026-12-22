#!/usr/bin/env bash
set -euo pipefail

body="$(curl -fsS http://localhost:8080/v1/info 2>/dev/null)" || exit 1
[[ "${body}" == *'"state":"ACTIVE"'* && "${body}" == *'"starting":false'* ]]
