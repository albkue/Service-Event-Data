#!/usr/bin/env sh
set -eu

CONNECT_URL="${KAFKA_CONNECT_URL:-http://kafka-connect:8083}"
CONNECTOR_NAME="${DEBEZIUM_CONNECTOR_NAME:-mongodb-roadside-ops}"
MONGO_ROOT_USER="${MONGO_ROOT_USER:-admin}"
MONGO_ROOT_PASSWORD="${MONGO_ROOT_PASSWORD:-change_me_root_password}"
MONGO_REPLICA_SET="${MONGO_REPLICA_SET:-rs0}"
MONGO_DATABASE="${MONGO_DATABASE:-roadside_ops}"

echo "[debezium-init] Waiting for Kafka Connect at ${CONNECT_URL}..."
until curl -sf "${CONNECT_URL}/connectors" >/dev/null 2>&1; do
  sleep 3
done

PAYLOAD=$(sed \
  -e "s|\${MONGO_ROOT_USER}|${MONGO_ROOT_USER}|g" \
  -e "s|\${MONGO_ROOT_PASSWORD}|${MONGO_ROOT_PASSWORD}|g" \
  -e "s|\${MONGO_REPLICA_SET}|${MONGO_REPLICA_SET}|g" \
  -e "s|\${MONGO_DATABASE}|${MONGO_DATABASE}|g" \
  /scripts/mongodb-connector.json.tpl)

echo "[debezium-init] Registering connector '${CONNECTOR_NAME}' idempotently (PUT)..."
curl -sf -X PUT \
  -H "Content-Type: application/json" \
  --data "${PAYLOAD}" \
  "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" >/dev/null

echo "[debezium-init] Connector '${CONNECTOR_NAME}' registered successfully."
