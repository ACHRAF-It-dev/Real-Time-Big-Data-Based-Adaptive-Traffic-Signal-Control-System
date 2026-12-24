#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_INTERNAL_BOOTSTRAP:-kafka:29092}"
TOPICS=(
  "${TOPIC_RAW:-traffic.raw}"
  "${TOPIC_METRICS:-traffic.metrics.windowed}"
  "${TOPIC_COMMANDS:-traffic.control.commands}"
  "${TOPIC_ACKS:-traffic.control.acks}"
  "${TOPIC_SUMMARY:-traffic.experiment.summary}"
)

echo "[kafka-init] Waiting for Kafka at ${BOOTSTRAP}..."
until /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "${BOOTSTRAP}" >/dev/null 2>&1; do
  sleep 2
done

for topic in "${TOPICS[@]}"; do
  echo "[kafka-init] Creating topic if missing: ${topic}"
  /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions 3 \
    --replication-factor 1
done

echo "[kafka-init] Active topics:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP}" --list
