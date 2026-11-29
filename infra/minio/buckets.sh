#!/usr/bin/env bash
# Creates the four MinIO buckets used by the medallion layers. Owner: member 3.
# Requires the MinIO client (mc) and a running MinIO server.
set -euo pipefail

ALIAS=${MINIO_ALIAS:-local}
mc alias set "$ALIAS" "${MINIO_URL:-http://localhost:9000}" "${MINIO_USER:-minioadmin}" "${MINIO_PASSWORD:-minioadmin}"

for bucket in bronze silver gold quarantine; do
  mc mb --ignore-existing "$ALIAS/$bucket"
done
echo "Buckets ready: bronze, silver, gold, quarantine"
