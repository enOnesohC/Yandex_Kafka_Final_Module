#!/bin/bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP:-kafka-0-1:9092,kafka-1-1:9092,kafka-2-1:9092}"
CLIENT_CONFIG="${KAFKA_CLIENT_CONFIG:-/opt/scripts/client-ssl.properties}"

# source — кластер, с которого читает MirrorMaker;
# target — кластер, в который MirrorMaker пишет.
CLUSTER_ROLE="${KAFKA_CLUSTER_ROLE:-source}"

# ── Principals ───────────────────────────────────────────────
FILTER="User:filter-service"
RECOMMENDATION="User:recomendation-service"
SCHEMA_REGISTRY_1="User:schema-registry-1"
SCHEMA_REGISTRY_2="User:schema-registry-2"
CONNECT="User:connect"
MIRRORMAKER="User:mirrormaker"
UI_1="User:ui-1"
UI_2="User:ui-2"
KSQL="User:ksqldb"

echo "waiting for kafka to accept connections..."
until kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
        --command-config "$CLIENT_CONFIG" --list >/dev/null 2>&1; do
  echo "kafka not ready, retrying in 5s"
  sleep 5
done

echo "kafka is ready, creating topics..."

# ── Создание топиков ─────────────────────────────────────────
create_topic() {
  local topic="$1"
  shift
  kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --command-config "$CLIENT_CONFIG" \
    --create --if-not-exists --topic "$topic" \
    --partitions 3 --replication-factor 3 \
    --config min.insync.replicas=2 "$@"
}

create_compact_topic() {
  local topic="$1"
  kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
    --command-config "$CLIENT_CONFIG" \
    --create --if-not-exists --topic "$topic" \
    --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy=compact
}

for topic in products recommendations find_product filtered_products; do
  create_topic "$topic"
done

# user_search_tags — событийный поток для ksqlDB STREAM.
# Политика delete (не compact): иначе компакция удалит старые теги
# одного пользователя, и COLLECT_SET потеряет историю.
# Changelog таблицы user_tags ksqlDB сам создаёт compacted.
create_topic "user_search_tags"

# Если топик ранее был создан compacted — приводим к delete (идемпотентно).
kafka-configs.sh --bootstrap-server "$BOOTSTRAP" \
  --command-config "$CLIENT_CONFIG" \
  --entity-type topics --entity-name user_search_tags \
  --alter --add-config cleanup.policy=delete,retention.ms=604800000

# Schema Registry и Kafka Connect
create_compact_topic "_schemas"
create_compact_topic "connect-config-storage"
create_compact_topic "connect-offset-storage"
create_compact_topic "connect-status-storage"

echo "topics created."

# ── ACL ───────────────────────────────────────────────────────
add_acl() {
  kafka-acls.sh --bootstrap-server "$BOOTSTRAP" \
    --command-config "$CLIENT_CONFIG" \
    --add "$@"
}

echo "adding ACLs..."

# ============================================================
# filter-service
# ============================================================
add_acl --allow-principal "$FILTER" \
  --operation Read --operation Describe \
  --topic products

add_acl --allow-principal "$FILTER" \
  --operation Write --operation Describe \
  --topic filtered_products

add_acl --allow-principal "$FILTER" \
  --operation Write --operation Describe \
  --topic find_product

add_acl --allow-principal "$FILTER" \
  --operation Read \
  --group filtered_products

add_acl --allow-principal "$FILTER" \
  --operation Read --operation Write --operation Create --operation Describe \
  --topic filtered_products-__assignor-__leader

# ============================================================
# recomendation-service
# ============================================================
for topic in filtered_products find_product; do
  add_acl --allow-principal "$RECOMMENDATION" \
    --operation Read --operation Describe \
    --topic "$topic"
done

add_acl --allow-principal "$RECOMMENDATION" \
  --operation Write --operation Describe \
  --topic recommendations

add_acl --allow-principal "$RECOMMENDATION" \
  --operation Write --operation Describe \
  --topic user_search_tags

# group: Faust app_id = recomendation_service (подчёркивание).
# На всякий случай даём и вариант с дефисом.
add_acl --allow-principal "$RECOMMENDATION" --operation Read --group recomendation_service
add_acl --allow-principal "$RECOMMENDATION" --operation Read --group recomendation-service

add_acl --allow-principal "$RECOMMENDATION" \
  --operation Read --operation Write --operation Create --operation Describe \
  --topic recomendation_service-__assignor-__leader

# ============================================================
# ksqlDB — только на target-кластере (аналитика читает target)
# ============================================================
if [[ "$CLUSTER_ROLE" == "target" ]]; then
  add_acl --allow-principal "$KSQL" --operation Describe --cluster
  add_acl --allow-principal "$KSQL" --operation DescribeConfigs --cluster

  # входной stream: Read + Describe + DescribeConfigs (обязательно!)
  add_acl --allow-principal "$KSQL" \
    --operation Read --operation Describe --operation DescribeConfigs \
    --topic user_search_tags

  # выходная таблица
  add_acl --allow-principal "$KSQL" \
    --operation Read --operation Write --operation Create \
    --operation Describe --operation DescribeConfigs \
    --operation Alter --operation AlterConfigs \
    --topic user_tags

  # internal топики ksqlDB
  add_acl --allow-principal "$KSQL" \
    --operation All \
    --topic _confluent-ksql- \
    --resource-pattern-type prefixed

  # consumer group
  add_acl --allow-principal "$KSQL" \
    --operation Read \
    --group _confluent-ksql- \
    --resource-pattern-type prefixed

  # transactional id (нужен для CREATE STREAM/TABLE)
  add_acl --allow-principal "$KSQL" \
    --operation Describe \
    --transactional-id ksql_service_1

  add_acl --allow-principal "$KSQL" \
    --operation Write \
    --transactional-id ksql_service_1
fi

# ============================================================
# Kafka Connect
# ============================================================
for topic in connect-config-storage connect-offset-storage connect-status-storage; do
  add_acl --allow-principal "$CONNECT" --operation All --topic "$topic"
done

add_acl --allow-principal "$CONNECT" --operation Read --group kafka-connect

for topic in filtered_products recommendations find_product; do
  add_acl --allow-principal "$CONNECT" \
    --operation Read --operation Describe \
    --topic "$topic"
done

for group in connect-jdbc-sink-filtered-products connect-jdbc-sink-recomends; do
  add_acl --allow-principal "$CONNECT" --operation Read --group "$group"
done

add_acl --allow-principal "$CONNECT" --operation Describe --cluster

# ============================================================
# Kafka UI
# ============================================================
for ui in "$UI_1" "$UI_2"; do
  add_acl --allow-principal "$ui" --operation Describe --cluster

  add_acl --allow-principal "$ui" \
    --operation Read --operation Describe \
    --topic '*'

  add_acl --allow-principal "$ui" \
    --operation Read --operation Describe \
    --group '*'

  add_acl --allow-principal "$ui" \
    --operation DescribeConfigs \
    --topic '*'
done

# ============================================================
# MirrorMaker 2
# ============================================================
add_acl --allow-principal "$MIRRORMAKER" --operation Describe --cluster

add_acl --allow-principal "$MIRRORMAKER" \
  --operation Read --operation Describe --operation DescribeConfigs \
  --topic '*'

add_acl --allow-principal "$MIRRORMAKER" \
  --operation Read --operation Describe \
  --group '*'

add_acl --allow-principal "$MIRRORMAKER" \
  --operation All \
  --topic 'mm2-' \
  --resource-pattern-type prefixed

if [[ "$CLUSTER_ROLE" == "target" ]]; then
  add_acl --allow-principal "$MIRRORMAKER" \
    --operation Write --operation Create \
    --operation Alter --operation AlterConfigs \
    --operation Describe --operation DescribeConfigs \
    --topic '*'

  for topic in \
    mm2-configs.source.internal \
    mm2-offsets.source.internal \
    mm2-status.source.internal \
    mm2-offset-syncs.source.internal \
    source.heartbeats \
    source.checkpoints.internal
  do
    add_acl --allow-principal "$MIRRORMAKER" \
      --operation Read --operation Write --operation Create \
      --operation Describe --operation DescribeConfigs --operation Alter \
      --topic "$topic"
  done

  add_acl --allow-principal "$MIRRORMAKER" \
    --operation Read --operation Describe \
    --group mirrormaker2-cluster


fi

echo "ACLs added."