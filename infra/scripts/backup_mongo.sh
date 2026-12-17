#!/usr/bin/env bash
set -euo pipefail

# Scheduled MongoDB replica set backup using --oplog for point-in-time consistency (FR-13).
STAMP="${1:-$(date -u +%Y%m%dT%H%M%SZ)}"
BACKUP_DIR="${BACKUP_DIR:-/opt/platform/backups}"
MONGO_ROOT_USER="${MONGO_ROOT_USER:-admin}"
MONGO_ROOT_PASSWORD="${MONGO_ROOT_PASSWORD:-change_me_root_password}"
MONGO_REPLICA_SET="${MONGO_REPLICA_SET:-rs0}"
MONGO_DATABASE="${MONGO_DATABASE:-roadside_ops}"
MONGO_BACKUP_URI="${MONGO_BACKUP_URI:-mongodb://${MONGO_ROOT_USER}:${MONGO_ROOT_PASSWORD}@mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=${MONGO_REPLICA_SET}&authSource=admin&readPreference=secondaryPreferred}"

mkdir -p "${BACKUP_DIR}"
ARCHIVE_PATH="${BACKUP_DIR}/${MONGO_DATABASE}_${STAMP}.archive.gz"

echo "[backup_mongo] Starting mongodump --oplog to ${ARCHIVE_PATH}..."
mongodump \
  --uri="${MONGO_BACKUP_URI}" \
  --oplog \
  --gzip \
  --archive="${ARCHIVE_PATH}"

SIZE_BYTES=$(wc -c < "${ARCHIVE_PATH}")
echo "[backup_mongo] Backup complete: ${ARCHIVE_PATH} (${SIZE_BYTES} bytes)"
