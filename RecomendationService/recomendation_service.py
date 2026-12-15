import os
import ssl
import json
from uuid import uuid4

import faust
import psycopg
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from confluent_kafka.schema_registry.json_schema import JSONSerializer


def _build_broker() -> str:
    raw = os.getenv("KAFKA_BROKER", "localhost:9094")
    return raw if "://" in raw else f"kafka://{raw}"


def _build_ssl_context() -> ssl.SSLContext:
    """SSL context для faust/aiokafka (PEM-файлы)."""
    ca   = os.getenv("KAFKA_SSL_CAFILE",   "/certs/ca.crt")
    cert = os.getenv("KAFKA_SSL_CERTFILE", "/certs/recomendation-service.crt")
    key  = os.getenv("KAFKA_SSL_KEYFILE",  "/certs/recomendation-service.key")

    ctx = ssl.create_default_context(cafile=ca)
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    # На брокере ssl.endpoint.identification.algorithm="" — отключаем hostname проверку
    ctx.check_hostname = False
    return ctx


def delivery_report(err, msg):
    if err is not None:
        print(f"[DELIVERY-FAIL] {msg.topic()}[{msg.partition()}] err={err!r}")
    else:
        print(f"[DELIVERY-OK] {msg.topic()}[{msg.partition()}] @ {msg.offset()}")


def to_dict(obj, ctx=None):
    if isinstance(obj, (str, bytes)):
        return json.loads(obj)
    return obj


RECOMENDATION_SCHEMA_STR = json.dumps({
    "$schema": "http://json-schema.org/draft-07/schema#",
    "title": "Recomendation",
    "type": "object",
    "required": ["username", "recomendations"],
    "properties": {
        "username":       {"type": "string"},
        "recomendations": {"type": "string"},
    },
}, separators=(",", ":"))


class RecomendationProducer(Producer):
    def __init__(self, topic: str):
        self.topic = topic
        self.subject = topic + "-value"

        bootstrap_servers = os.getenv(
            "KAFKA_PRODUCER_BROKERS",
            "kafka-0-1:9092,kafka-1-1:9092,kafka-2-1:9092",
        )
        self.schema_registry_url = os.getenv(
            "SCHEMA_REGISTRY_URL", "http://schema-registry-1:8081"
        )

        # SSL для confluent_kafka Producer (PKCS12 из смонтированного .p12)
        super().__init__({
            "bootstrap.servers": bootstrap_servers,
            "security.protocol": "SSL",

            # Клиентский сертификат + ключ (PKCS#12)
            "ssl.keystore.location": "/certs/recomendation-service.keystore.p12",
            "ssl.keystore.password": "password",

            # CA-сертификат (PEM) — вместо truststore
            "ssl.ca.location": "/certs/ca.crt",

            # Отключаем проверку hostname (брокерские SAN не совпадают с именем контейнера)
            "ssl.endpoint.identification.algorithm": "none",
        })

        self.schema_registry_client = SchemaRegistryClient({"url": self.schema_registry_url})
        self._register_schema()

    def _register_schema(self):
        try:
            latest = self.schema_registry_client.get_latest_version(self.subject)
            print(f"[SCHEMA] already registered for {self.subject}, id={latest.schema_id}")
        except Exception:
            schema_object = Schema(RECOMENDATION_SCHEMA_STR, "JSON")
            schema_id = self.schema_registry_client.register_schema(self.subject, schema_object)
            print(f"[SCHEMA] registered for {self.subject}, id={schema_id}")

    def send_message(self, message: dict):
        serializer = JSONSerializer(
            RECOMENDATION_SCHEMA_STR, self.schema_registry_client, to_dict
        )
        context = SerializationContext(self.topic, MessageField.VALUE)
        serialized_value = serializer(message, context)
        print(f"[DEBUG] value[:10] = {serialized_value[:10].hex()}")
        self.produce(
            self.topic,
            key=str(uuid4()),
            value=serialized_value,
            callback=delivery_report,
        )
        self.flush()


CONNINFO = os.getenv(
    "PG_CONNINFO",
    "host=postgres port=5432 dbname=shop user=postgres-user password=postgres-pw",
)


async def find_product_tags(product_name: str):
    async with await psycopg.AsyncConnection.connect(CONNINFO) as aconn:
        async with aconn.cursor() as cur:
            await cur.execute(
                "SELECT tags FROM products WHERE name = %s LIMIT 1;",
                (product_name,),
            )
            row = await cur.fetchone()
    if not row or not row[0]:
        return None
    return row[0]


# ← Главное изменение: broker_credentials=SSLContext
app = faust.App(
    "recomendation_service",
    broker=_build_broker(),
    broker_credentials=_build_ssl_context(),
    key_type=str,
)

find_product_topic = app.topic("find_product", key_type=str)

recomendation_producer = RecomendationProducer("recommendations")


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

            tags_json = await find_product_tags(product_name)
            if not tags_json:
                print(f"[SKIP] no tags for product {product_name!r}")
                continue

            recomendation_producer.send_message({
                "username": username,
                "recomendations": tags_json,
            })
            print(f"[OK] {username!r} -> {tags_json}")
        except Exception as e:
            print(f"[ERROR] failed to process find_product: {e!r}")
