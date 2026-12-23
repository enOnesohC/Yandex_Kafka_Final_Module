import os
import ssl
import json

import faust
import psycopg


def _build_broker() -> str:
    raw = os.getenv("KAFKA_BROKER", "localhost:9094")
    return raw if "://" in raw else f"kafka://{raw}"


def _build_ssl_context() -> ssl.SSLContext:
    ca   = os.getenv("KAFKA_SSL_CAFILE",   "/certs/ca.crt")
    cert = os.getenv("KAFKA_SSL_CERTFILE", "/certs/recomendation-service.crt")
    key  = os.getenv("KAFKA_SSL_KEYFILE",  "/certs/recomendation-service.key")

    ctx = ssl.create_default_context(cafile=ca)
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    ctx.check_hostname = False
    return ctx


CONNINFO = os.getenv(
    "PG_CONNINFO",
    "host=postgres port=5432 dbname=shop user=postgres-user password=postgres-pw",
)


async def find_product_tags(product_name: str) -> list[str] | None:
    async with await psycopg.AsyncConnection.connect(CONNINFO) as aconn:
        async with aconn.cursor() as cur:
            await cur.execute(
                "SELECT tags FROM products WHERE name = %s LIMIT 1;",
                (product_name,),
            )
            row = await cur.fetchone()
    if not row or not row[0]:
        return None

    raw = row[0]
    try:
        tags = json.loads(raw) if isinstance(raw, str) else raw
    except Exception:
        return None

    if not isinstance(tags, list):
        return None

    return [str(t).strip() for t in tags if t is not None and str(t).strip()]


app = faust.App(
    "recomendation_service",
    broker=_build_broker(),
    broker_credentials=_build_ssl_context(),
    key_type=str,
    topic_allow_declare=False,
    topic_disable_leader=True,
)

app.conf.consumer_auto_offset_reset = "earliest"

find_product_topic = app.topic("find_product", key_type=str)
user_search_tags_topic = app.topic("user_search_tags", key_type=str, value_type=bytes)


@app.agent(find_product_topic)
async def process_find_product(stream):
    async for message in stream:
        try:
            if isinstance(message, (bytes, bytearray, str)):
                data = json.loads(message)
            elif isinstance(message, dict):
                data = message
            else:
                print(f"[SKIP] unexpected type: {type(message)}")
                continue

            username = data.get("username")
            product_name = data.get("name")
            if not username or not product_name:
                print(f"[SKIP] missing username/name: {data}")
                continue

            tags = await find_product_tags(product_name)
            if not tags:
                print(f"[SKIP] no tags for product {product_name!r}")
                continue

            for tag in tags:
                await user_search_tags_topic.send(
                    key=username,
                    value=json.dumps({"tag": tag}, ensure_ascii=False).encode("utf-8"),
                )

            print(f"[OK] {username!r} -> {len(tags)} tags sent to user_search_tags")
        except Exception as e:
            print(f"[ERROR] failed to process find_product: {e!r}")

user_tags_changelog_topic = app.topic("user_tags", key_type=str, value_type=bytes)
recommendations_topic = app.topic("recommendations", key_type=str, value_type=bytes)


async def find_products_by_tags(tags: list[str]) -> list[str]:
    if not tags:
        return []
    async with await psycopg.AsyncConnection.connect(CONNINFO) as aconn:
        async with aconn.cursor() as cur:
            await cur.execute(
                "SELECT name, tags FROM products WHERE tags IS NOT NULL;"
            )
            rows = await cur.fetchall()
    user_tags = set(tags)
    matched: list[str] = []
    for name, tags_json in rows:
        try:
            product_tags = set(json.loads(tags_json))
        except Exception:
            continue
        if user_tags & product_tags:
            matched.append(name)
    return matched


@app.agent(user_tags_changelog_topic)
async def recompute_recommendations(stream):
    async for msg in stream:
        try:
            key = stream.current_event.key
            if isinstance(key, (bytes, bytearray)):
                key = key.decode("utf-8")

            data = json.loads(msg) if isinstance(msg, (bytes, bytearray)) else msg
            if not isinstance(data, dict):
                print(f"[RECO-SKIP] unexpected value type: {type(data)}")
                continue

            username = data.get("USERNAME") or data.get("username") or key
            all_tags = data.get("ALL_TAGS") or data.get("all_tags") or []
            if not username:
                print(f"[RECO-SKIP] no username in msg: key={key!r} data={data!r}")
                continue

            products = await find_products_by_tags(all_tags)
            await recommendations_topic.send(
                key=username,
                value=json.dumps(
                    {"recomendations": products},
                    ensure_ascii=False,
                ).encode("utf-8"),
            )
            print(f"[RECO] {username!r} -> {len(products)} products")
        except Exception as e:
            print(f"[RECO-ERROR] {e!r}")
