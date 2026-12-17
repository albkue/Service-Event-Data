#!/usr/bin/env bash
set -euo pipefail

# Restore and verify a mongodump --oplog --gzip archive into a clean target instance (FR-13).
if [ $# -lt 1 ]; then
  echo "Usage: $0 <archive_path> [target_mongo_uri]"
  exit 1
fi

ARCHIVE_PATH="$1"
TARGET_URI="${2:-mongodb://admin:change_me_root_password@localhost:27020/?authSource=admin}"
DB_NAME="${MONGO_DATABASE:-roadside_ops}"

if [ ! -f "${ARCHIVE_PATH}" ]; then
  echo "[restore_mongo] ERROR: archive not found at ${ARCHIVE_PATH}"
  exit 1
fi

echo "[restore_mongo] Restoring ${ARCHIVE_PATH} into target instance..."
mongorestore \
  --uri="${TARGET_URI}" \
  --oplogReplay \
  --gzip \
  --drop \
  --archive="${ARCHIVE_PATH}"

echo "[restore_mongo] Verifying restored collection counts in '${DB_NAME}'..."
mongosh "${TARGET_URI}" --quiet --eval "
const dbRef = db.getSiblingDB('${DB_NAME}');
['classes', 'parts', 'drivers', 'service_requests', 'search_events'].forEach(col => {
  print(col + ': ' + dbRef.getCollection(col).countDocuments());
});
"
echo "[restore_mongo] Restore & count verification complete."
