import os
import ssl
import json
from pathlib import Path
from uuid import uuid4

import faust
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from confluent_kafka.schema_registry.json_schema import JSONSerializer

from LeadListProducts import read_products


def _build_broker() -> str:
    raw = os.getenv("KAFKA_BROKER", "localhost:9094")
    return raw if "://" in raw else f"kafka://{raw}"


def _build_ssl_context() -> ssl.SSLContext:           # ← NEW
    """SSL context для faust/aiokafka (PEM-файлы)."""
    ca   = os.getenv("KAFKA_SSL_CAFILE",   "/certs/ca.crt")
    cert = os.getenv("KAFKA_SSL_CERTFILE", "/certs/filter-service.crt")
    key  = os.getenv("KAFKA_SSL_KEYFILE",  "/certs/filter-service.key")

    ctx = ssl.create_default_context(cafile=ca)
    ctx.load_cert_chain(certfile=cert, keyfile=key)
    ctx.check_hostname = False
    return ctx


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


def to_dict(obj, ctx=None):
    if isinstance(obj, (str, bytes)):
        return json.loads(obj)
    return obj


PRODUCT_SCHEMA_STR = json.dumps(
    json.loads(Path("json-shema.json").read_text(encoding="utf-8")),
    separators=(",", ":"),
)


class ProducerObj(Producer):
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

        # ← CHANGED: SSL для confluent_kafka (librdkafka)
        super().__init__({
            "bootstrap.servers": bootstrap_servers,
            "security.protocol": "SSL",
            "ssl.keystore.location": "/certs/filter-service.keystore.p12",
            "ssl.keystore.password": "password",
            "ssl.ca.location": "/certs/ca.crt",
            "ssl.endpoint.identification.algorithm": "none",
        })

        self.schema_registry_client = SchemaRegistryClient({"url": self.schema_registry_url})
        self._register_schema()

    def _register_schema(self):
        try:
            latest = self.schema_registry_client.get_latest_version(self.subject)
            print(f"[SCHEMA] already registered for {self.subject}, id={latest.schema_id}")
        except Exception:
            schema_object = Schema(PRODUCT_SCHEMA_STR, "JSON")
            schema_id = self.schema_registry_client.register_schema(self.subject, schema_object)
            print(f"[SCHEMA] registered for {self.subject}, id={schema_id}")

    def send_message(self, message):
        serializer = JSONSerializer(PRODUCT_SCHEMA_STR, self.schema_registry_client, to_dict)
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


class Product(faust.Record):
    product_id: str
    sku: str = None
    store_id: str = None
    name: str = None
    description: str = None
    category: str = None
    brand: str = None
    price_amount: float = None
    price_currency: str = None
    stock_available: int = 0
    stock_reserved: int = 0
    tags: list[str] = None
    images: list[dict] = None
    specifications: dict = None
    index: str = "products"
    created_at: str = None
    updated_at: str = None


# ← CHANGED: добавляем broker_credentials с SSLContext
app = faust.App(
    "filtered_products",
    broker=_build_broker(),
    broker_credentials=_build_ssl_context(),
    key_type=str,
)

products_topic = app.topic("products", key_type=str)

filtered_producer = ProducerObj("filtered_products")


def get_blocked() -> set[str]:
    return {str(p).strip().lower() for p in read_products()}


@app.agent(products_topic)
async def filter_products(stream):
    async for message in stream:
        try:
            if isinstance(message, (bytes, bytearray, str)):
                data = json.loads(message)
            elif isinstance(message, dict):
                data = message
            else:
                print(f"[SKIP] unexpected type: {type(message)}")
                continue

            blocked = get_blocked()
            name = (data.get("name") or "").strip().lower()
            if name and name in blocked:
                continue

            price = data.get("price") or {}
            stock = data.get("stock") or {}

            flat = {
                "product_id":      data.get("product_id"),
                "sku":             data.get("sku"),
                "store_id":        data.get("store_id"),
                "name":            data.get("name"),
                "description":     data.get("description"),
                "category":        data.get("category"),
                "brand":           data.get("brand"),
                "price_amount":    price.get("amount"),
                "price_currency":  price.get("currency"),
                "stock_available": stock.get("available", 0),
                "stock_reserved":  stock.get("reserved", 0),
                "tags":            json.dumps(data.get("tags"), ensure_ascii=False)
                                   if data.get("tags") is not None else None,
                "images":          json.dumps(data.get("images"), ensure_ascii=False)
                                   if data.get("images") is not None else None,
                "specifications":  json.dumps(data.get("specifications"), ensure_ascii=False)
                                   if data.get("specifications") is not None else None,
                "index":           data.get("index", "products"),
                "created_at":      data.get("created_at"),
                "updated_at":      data.get("updated_at"),
            }

            filtered_producer.send_message(flat)
        except Exception as e:
            print(f"[ERROR] failed to process message: {e!r}")