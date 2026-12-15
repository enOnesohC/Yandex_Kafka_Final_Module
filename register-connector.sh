#!/bin/bash
CONNECT_URL="http://kafka-connect:8083"

register_connector() {
  local CONNECTOR_NAME="$1"
  local JSON_FILE="$2"

  echo "=========================================="
  echo "🔍 Обработка коннектора: $CONNECTOR_NAME"
  echo "   Файл: $JSON_FILE"

  if [ ! -f "$JSON_FILE" ]; then
    echo "❌ ОШИБКА: файл $JSON_FILE не найден!"
    return 1
  fi

  local HTTP_CODE
  HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" "$CONNECT_URL/connectors/$CONNECTOR_NAME")
  echo "   HTTP код проверки существования: $HTTP_CODE"

  if [ "$HTTP_CODE" = "200" ]; then
    echo "⚠️  Коннектор существует. Обновляем конфигурацию (PUT)..."
    local CONFIG_JSON RESPONSE
    CONFIG_JSON=$(python3 -c "import json,sys; print(json.dumps(json.load(open(sys.argv[1]))['config']))" "$JSON_FILE")
    RESPONSE=$(curl -s -w "\n[HTTP %{http_code}]" -X PUT \
         -H "Content-Type: application/json" \
         --data "$CONFIG_JSON" \
         "$CONNECT_URL/connectors/$CONNECTOR_NAME/config")
    echo "   Ответ: $RESPONSE"
  else
    echo "🚀 Регистрация нового коннектора (POST)..."
    local RESPONSE
    RESPONSE=$(curl -s -w "\n[HTTP %{http_code}]" -X POST \
         -H "Content-Type: application/json" \
         --data @"$JSON_FILE" \
         "$CONNECT_URL/connectors")
    echo "   Ответ: $RESPONSE"
  fi

  echo ""
  return 0
}

echo "⏳ Ожидание доступности Kafka Connect..."
until curl -s -o /dev/null -w "%{http_code}" "$CONNECT_URL/connectors" | grep -q "200"; do
  echo "   Kafka Connect ещё не готов, повтор через 5 секунд..."
  sleep 5
done
echo "✅ Kafka Connect доступен."
echo ""

register_connector "jdbc-sink-filtered-products"  "/config/sink-products.json"
register_connector "jdbc-sink-recomends"          "/config/sink-recomends.json"

echo "=========================================="
echo "🎉 Готово. Статусы коннекторов:"
for name in "jdbc-sink-filtered-products" "jdbc-sink-recomends"; do
  echo "--- $name ---"
  STATUS=$(curl -s -w "%{http_code}" -o /tmp/st.json "$CONNECT_URL/connectors/$name/status")
  if [ "$STATUS" = "200" ]; then
    python3 -m json.tool /tmp/st.json
  else
    echo "❌ нет коннектора $name (HTTP $STATUS)"
  fi
done