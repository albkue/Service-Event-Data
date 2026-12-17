#!/usr/bin/env bash
set -euo pipefail

RS_NAME="${MONGO_REPLICA_SET:-rs0}"
ROOT_USER="${MONGO_ROOT_USER:-admin}"
ROOT_PASS="${MONGO_ROOT_PASSWORD:-change_me_root_password}"
APP_USER="${MONGO_APP_USER:-roadside_app}"
APP_PASS="${MONGO_APP_PASSWORD:-change_me_app_password}"
APP_DB="${MONGO_DATABASE:-roadside_ops}"

echo "[mongo-init] Waiting for mongo1, mongo2, mongo3 to accept connections..."
for host in mongo1 mongo2 mongo3; do
  until mongosh --host "$host" --port 27017 --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; do
    sleep 2
  done
  echo "[mongo-init] $host is reachable."
done

echo "[mongo-init] Checking replica set '$RS_NAME' status..."
mongosh "mongodb://${ROOT_USER}:${ROOT_PASS}@mongo1:27017/admin?directConnection=true" --quiet --eval "
try {
  const status = rs.status();
  print('[mongo-init] Replica set already initialized: ' + status.set);
} catch (err) {
  print('[mongo-init] Initiating replica set ${RS_NAME}...');
  rs.initiate({
    _id: '${RS_NAME}',
    members: [
      { _id: 0, host: 'mongo1:27017', priority: 2 },
      { _id: 1, host: 'mongo2:27017', priority: 1 },
      { _id: 2, host: 'mongo3:27017', priority: 1 }
    ]
  });
}
"

echo "[mongo-init] Waiting for PRIMARY election..."
for i in $(seq 1 30); do
  IS_PRIMARY=$(mongosh "mongodb://${ROOT_USER}:${ROOT_PASS}@mongo1:27017/admin?directConnection=true" --quiet --eval "db.hello().isWritablePrimary" | tr -d '\r\n')
  if [ "$IS_PRIMARY" = "true" ]; then
    echo "[mongo-init] Primary elected on mongo1."
    break
  fi
  sleep 2
done

echo "[mongo-init] Ensuring application user '${APP_USER}' on '${APP_DB}'..."
mongosh "mongodb://${ROOT_USER}:${ROOT_PASS}@mongo1:27017,mongo2:27017,mongo3:27017/admin?replicaSet=${RS_NAME}" --quiet --eval "
const appDb = db.getSiblingDB('${APP_DB}');
const existing = appDb.getUser('${APP_USER}');
if (!existing) {
  appDb.createUser({
    user: '${APP_USER}',
    pwd: '${APP_PASS}',
    roles: [
      { role: 'readWrite', db: '${APP_DB}' },
      { role: 'dbAdmin', db: '${APP_DB}' }
    ]
  });
  print('[mongo-init] Created application user ${APP_USER}.');
} else {
  print('[mongo-init] Application user ${APP_USER} already exists.');
}
"

echo "[mongo-init] Applying idempotent indexes..."
MONGO_DATABASE="${APP_DB}" mongosh "mongodb://${ROOT_USER}:${ROOT_PASS}@mongo1:27017,mongo2:27017,mongo3:27017/admin?replicaSet=${RS_NAME}" --quiet /scripts/init-indexes.js

echo "[mongo-init] Done."
