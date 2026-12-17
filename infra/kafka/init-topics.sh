#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
DB_NAME="${MONGO_DATABASE:-roadside_ops}"

COLLECTIONS=(
  "service_requests"
  "drivers"
  "parts"
  "search_events"
  "classes"
)

echo "[kafka-init] Waiting for Kafka broker at ${BOOTSTRAP}..."
until /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list >/dev/null 2>&1; do
  sleep 2
done

for col in "${COLLECTIONS[@]}"; do
  CDC_TOPIC="ops.${DB_NAME}.${col}"
  DLQ_TOPIC="ops.dlq.${col}"
  echo "[kafka-init] Ensuring topic ${CDC_TOPIC} and ${DLQ_TOPIC}..."
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists --topic "${CDC_TOPIC}" --partitions 3 --replication-factor 1
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists --topic "${DLQ_TOPIC}" --partitions 1 --replication-factor 1
done

/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
  --create --if-not-exists --topic "ops.dlq.connect" --partitions 1 --replication-factor 1
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" \
  --create --if-not-exists --topic "ops.dlq.unknown" --partitions 1 --replication-factor 1

echo "[kafka-init] All CDC and DLQ topics ready."
