import argparse
import json
import uuid

import psycopg
import asyncio
import os
from confluent_kafka import Producer, serialization


def _ssl_config() -> dict:
    """
    SSL-конфиг для confluent_kafka (librdkafka), с дефолтами под локальный запуск с хоста.
    Все пути можно переопределить через env.
    """
    keystore    = os.getenv("KAFKA_SSL_KEYSTORE", "certs/filter-service.keystore.p12")
    keystore_pw = os.getenv("KAFKA_SSL_KEYSTORE_PASSWORD", "password")
    ca_file     = os.getenv("KAFKA_SSL_CAFILE", "certs/ca.crt")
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
            "localhost:9094,localhost:9095,localhost:9096",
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
        async with await psycopg.AsyncConnection.connect(self.CONNINFO) as aconn:
            async with aconn.cursor() as cur:
                await cur.execute(
                    "SELECT recomendations FROM recomends WHERE username = %s LIMIT 1;",
                    (value,),
                )
                row = await cur.fetchone()
                if not row or not row[0]:
                    return []
                try:
                    user_tags = set(json.loads(row[0]))
                except Exception:
                    return []

                await cur.execute(
                    "SELECT name, tags FROM products WHERE tags IS NOT NULL;"
                )
                rows = await cur.fetchall()

        result = []
        for name, tags_json in rows:
            try:
                product_tags = set(json.loads(tags_json))
            except Exception:
                continue
            if user_tags & product_tags:
                result.append(name)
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