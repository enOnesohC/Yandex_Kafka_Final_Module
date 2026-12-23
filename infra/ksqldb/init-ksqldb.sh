#!/bin/bash
set -euo pipefail

KSQL_URL="${KSQL_URL:-http://ksqldb-server:8088}"

echo "waiting for ksqldb to accept connections..."
until curl -s -o /dev/null -w "%{http_code}" "$KSQL_URL/info" | grep -q "200"; do
  echo "ksqldb not ready, retrying in 5s"
  sleep 5
done

echo "ksqldb is ready, creating stream and table..."

python3 - << 'EOF'
import json, os, sys, urllib.request, urllib.error

url = os.environ.get("KSQL_URL", "http://ksqldb-server:8088") + "/ksql"

def run_ksql(stmt):
    print(f">>> {stmt}")
    payload = json.dumps({
        "ksql": stmt,
        "streamsProperties": {
            "ksql.streams.auto.offset.reset": "earliest"
        }
    }).encode("utf-8")

    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/vnd.ksql.v1+json; charset=utf-8"},
        method="POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8")
            print(f"HTTP {resp.status}: {body}")
            data = json.loads(body)
            if isinstance(data, list) and data:
                first = data[0]
                if first.get("@type") == "error" or "error_code" in first:
                    msg = first.get("message", "")
                    if "already exists" in msg.lower():
                        print("-> already exists, skipping")
                        return
                    print(f"!!! ksqlDB error: {msg}", file=sys.stderr)
                    sys.exit(1)
                status = first.get("commandStatus", {}).get("status")
                if status != "SUCCESS":
                    msg = first.get("commandStatus", {}).get("message", "")
                    if "already exists" in msg.lower():
                        print("-> already exists, skipping")
                        return
                    print(f"!!! ksqlDB command failed: {msg}", file=sys.stderr)
                    sys.exit(1)
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8")
        print(f"HTTP {e.code}: {body}")
        if "already exists" in body.lower():
            print("-> already exists, skipping")
            return
        print(f"!!! ksqlDB HTTP error {e.code}", file=sys.stderr)
        sys.exit(1)

run_ksql("""CREATE STREAM IF NOT EXISTS user_search_tags_s (
    username VARCHAR KEY,
    tag VARCHAR
) WITH (
    KAFKA_TOPIC='user_search_tags',
    VALUE_FORMAT='JSON',
    PARTITIONS=3,
    REPLICAS=3
);""")

run_ksql("""CREATE TABLE IF NOT EXISTS user_tags
WITH (
    KAFKA_TOPIC='user_tags',
    PARTITIONS=3,
    REPLICAS=3,
    VALUE_FORMAT='JSON'
) AS
SELECT
    username,
    COLLECT_SET(tag) AS all_tags
FROM user_search_tags_s
GROUP BY username
EMIT CHANGES;""")

run_ksql("""CREATE SOURCE TABLE IF NOT EXISTS recommendations (
    username VARCHAR PRIMARY KEY,
    recomendations ARRAY<VARCHAR>
) WITH (
    KAFKA_TOPIC='recommendations',
    VALUE_FORMAT='JSON',
    KEY_FORMAT='KAFKA',
    PARTITIONS=3,
    REPLICAS=3
);""")

print("ksqldb init complete.")
EOF