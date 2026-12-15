#!/bin/bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka-0-1:9092,kafka-1-1:9092,kafka-2-1:9092}"
CLIENT_CONFIG="${KAFKA_CLIENT_CONFIG:-/opt/scripts/client-ssl.properties}"

echo "waiting for kafka to accept connections..."
until kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
        --command-config "$CLIENT_CONFIG" --list >/dev/null 2>&1; do
  echo "kafka not ready, retrying in 5s"
  sleep 5
done

echo "kafka is ready, creating topics..."

for topic in products recommendations find_product filtered_products; do
  kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --command-config "$CLIENT_CONFIG" \
    --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 2
done

echo "topics created."