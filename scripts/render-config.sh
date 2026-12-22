#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

if [[ ! -f .env ]]; then
    echo "[x] .env is missing; run scripts/detect-resources.sh first" >&2
    exit 1
fi

set -a
# shellcheck disable=SC1091
source .env
set +a

umask 077
mkdir -p runtime/seaweedfs runtime/trino/catalog
chmod 700 runtime runtime/seaweedfs runtime/trino runtime/trino/catalog

cat > runtime/seaweedfs/s3.json <<EOF
{
  "identities": [
    {
      "name": "lakehouse",
      "credentials": [
        {
          "accessKey": "${S3_ACCESS_KEY}",
          "secretKey": "${S3_SECRET_KEY}"
        }
      ],
      "actions": [
        "Admin",
        "Read",
        "Write",
        "List",
        "Tagging"
      ]
    }
  ]
}
EOF
chmod 600 runtime/seaweedfs/s3.json

cat > runtime/trino/catalog/lakehouse.properties <<EOF
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://nessie:19120/iceberg/main/
iceberg.rest-catalog.warehouse=s3://warehouse/
iceberg.file-format=PARQUET
iceberg.metadata-cache.enabled=false
fs.s3.enabled=true
s3.endpoint=http://seaweedfs:8333
s3.region=us-east-1
s3.path-style-access=true
s3.aws-access-key=${S3_ACCESS_KEY}
s3.aws-secret-key=${S3_SECRET_KEY}
EOF
chmod 600 runtime/trino/catalog/lakehouse.properties

echo "[OK] rendered runtime/seaweedfs/s3.json and runtime/trino/catalog/lakehouse.properties"
