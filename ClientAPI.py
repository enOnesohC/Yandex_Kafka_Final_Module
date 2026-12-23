import argparse
import json
import uuid
import psycopg
import asyncio
import os
from confluent_kafka import Producer, serialization
import urllib.request

KSQLDB_URL = os.getenv("KSQLDB_URL", "http://localhost:8088")


def _ssl_config() -> dict:
    """
    SSL-конфиг для confluent_kafka (librdkafka), с дефолтами под локальный запуск с хоста.
    Все пути можно переопределить через env.
    """
    keystore = os.getenv("KAFKA_SSL_KEYSTORE", "certs/client-api.keystore.p12")
    keystore_pw = os.getenv("KAFKA_SSL_KEYSTORE_PASSWORD", "password")
    ca_file = os.getenv("KAFKA_SSL_CAFILE", "certs/ca.crt")
    return {
        "security.protocol": "SSL",
        "ssl.keystore.location": keystore,
        "ssl.keystore.password": keystore_pw,
        "ssl.ca.location": ca_file,
        "ssl.endpoint.identification.algorithm": "none",
    }


def error_callback(err):
    print(f"Something went wrong: {err}")


class ClientAPI(Producer):
    def __init__(self):
        bootstrap_servers = os.getenv(
            "KAFKA_PRODUCER_BROKERS",
            "127.0.0.1:9094,127.0.0.1:9095,127.0.0.1:9096",
        )
        conf = {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "retries": 3,
            "error_cb": error_callback,
            **_ssl_config(),           # ← NEW: SSL для mTLS
        }
        self.serializer = serialization.StringSerializer("utf_8")
        super().__init__(conf)

    def send_message(self, topic, key, value):
        try:
            self.produce(
                topic=topic,
                key=key,
                value=self.serializer(json.dumps(value)),
            )
            self.flush()
            print(f"Отправлено сообщение {value} в топик {topic}")
        except Exception as e:
            print(f"❌ Общая ошибка подключения или выполнения: {e}")


    CONNINFO = os.getenv(
        "PG_CONNINFO",
        "host=localhost port=5432 dbname=shop user=postgres-user password=postgres-pw",
    )

    def _get_user_tags_from_ksql(self, username: str) -> list[str]:
        safe_user = username.replace("'", "''")
        sql = f"SELECT all_tags FROM user_tags WHERE username = '{safe_user}';"
        payload = json.dumps({
            "ksql": sql,
            "streamsProperties": {},
        }).encode("utf-8")

        req = urllib.request.Request(
            f"{KSQLDB_URL}/query",
            data=payload,
            headers={
                "Content-Type": "application/vnd.ksql.v1+json; charset=utf-8",
                "Accept": "application/vnd.ksql.v1+json",
            },
            method="POST",
        )

        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                body = resp.read().decode("utf-8")
        except Exception as e:
            print(f"[ksqlDB] query error: {e}")
            return []

        # ksqlDB /query может вернуть:
        #   1) единый JSON-массив: [{"header":...}, {"row":...}]
        #   2) NDJSON: по одному объекту на строку
        # Пробуем сначала как единый JSON.
        items: list = []
        try:
            parsed = json.loads(body)
            if isinstance(parsed, list):
                items = parsed
            elif isinstance(parsed, dict):
                items = [parsed]
        except json.JSONDecodeError:
            for line in body.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, list):
                    items.extend(obj)
                elif isinstance(obj, dict):
                    items.append(obj)

        tags: list[str] = []
        for obj in items:
            if not isinstance(obj, dict):
                continue
            if obj.get("@type") == "statement_error":
                print(f"[ksqlDB] statement_error: {obj.get('message')}")
                return []
            row = obj.get("row")
            if not row:
                continue
            cols = row.get("columns") or []
            # Для SELECT all_tags: cols = [ ["tag1","tag2",...] ]
            # Для SELECT *:        cols = [ "alice", ["tag1","tag2",...] ]
            for col in cols:
                if isinstance(col, list):
                    tags.extend(str(t) for t in col)
                    break
        return tags

    async def _find_product_async(self, value: str) -> str | None:
        async with await psycopg.AsyncConnection.connect(self.CONNINFO) as aconn:
            async with aconn.cursor() as cur:
                await cur.execute(
                    "SELECT name FROM products WHERE name = %s LIMIT 1;",
                    (value,),
                )
                row = await cur.fetchone()
        return row[0] if row else "Товар отсутствует"

    def find_product(self, user: str, product: str) -> str | None:
        self.send_message("find_product", str(uuid.uuid4()), {"username": user, "name": product})
        return asyncio.run(self._find_product_async(product))

    async def _get_recomendations_async(self, value: str) -> list[str]:
        safe = value.replace("'", "''")
        sql = f"SELECT recomendations FROM recommendations WHERE username = '{safe}';"
        payload = json.dumps({"ksql": sql, "streamsProperties": {}}).encode("utf-8")
        req = urllib.request.Request(
            f"{KSQLDB_URL}/query",
            data=payload,
            headers={
                "Content-Type": "application/vnd.ksql.v1+json; charset=utf-8",
                "Accept": "application/vnd.ksql.v1+json",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                body = resp.read().decode("utf-8")
        except Exception as e:
            print(f"[ksqlDB] query error: {e}")
            return []

        items: list = []
        try:
            parsed = json.loads(body)
            items = parsed if isinstance(parsed, list) else [parsed]
        except json.JSONDecodeError:
            for line in body.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if isinstance(obj, list):
                    items.extend(obj)
                elif isinstance(obj, dict):
                    items.append(obj)

        result: list[str] = []
        for obj in items:
            if not isinstance(obj, dict):
                continue
            if obj.get("@type") == "statement_error":
                print(f"[ksqlDB] statement_error: {obj.get('message')}")
                return []
            row = obj.get("row")
            if not row:
                continue
            cols = row.get("columns") or []
            if cols and isinstance(cols[0], list):
                result.extend(str(p) for p in cols[0])
        return result

    def get_recomendations(self, value: str) -> list[str]:
        return asyncio.run(self._get_recomendations_async(value))


def main():
    if os.name == "nt":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    parser = argparse.ArgumentParser(description="CLI для ClientAPI")
    sub = parser.add_subparsers(dest="command", required=True)

    findProduct = sub.add_parser("find_product", help="Выполняет поиск продукта по введённому имени в БД")
    findProduct.add_argument("--product", type=str, required=True)
    findProduct.add_argument("--user", type=str, required=True)

    getRecomendations = sub.add_parser("get_recomendations", help="Выдаёт рекомендации для данного пользователя")
    getRecomendations.add_argument("--value", type=str, required=True)

    args = parser.parse_args()
    obj = ClientAPI()

    if args.command == "find_product":
        result = obj.find_product(args.user, args.product)
        print(result)
    elif args.command == "get_recomendations":
        result = obj.get_recomendations(args.value)
        print(result)


if __name__ == "__main__":
    main()