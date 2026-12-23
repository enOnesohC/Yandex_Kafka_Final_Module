import os
import ssl
import json
import time
import asyncio
from pathlib import Path
from uuid import uuid4

import asyncpg
import faust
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


# ─────────────────────────────────────────────────────────────
#  Проверка блокированных товаров по таблице bad_products
# ─────────────────────────────────────────────────────────────
class BadProductsChecker:
    """
    Кэш product_id из таблицы bad_products.

    - один пул asyncpg на процесс;
    - выборка из Postgres раз в `refresh_interval` секунд;
    - между обновлениями — O(1) проверка по set;
    - ленивый старт (первый вызов is_blocked инициализирует пул).
    """

    def __init__(self, dsn: str, refresh_interval: float = 30.0):
        self.dsn = dsn
        self.refresh_interval = refresh_interval
        self._pool: "asyncpg.Pool | None" = None
        self._cache: set[str] = set()
        self._last_refresh: float = 0.0
        self._lock = asyncio.Lock()

    async def start(self):
        if self._pool is not None:
            return
        last_err = None
        for attempt in range(30):  # ~60 секунд ожидания postgres
            try:
                self._pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=5)
                await self._refresh(force=True)
                return
            except Exception as e:
                last_err = e
                print(f"[BAD_PRODUCTS] connect attempt {attempt + 1} failed: {e!r}")
                await asyncio.sleep(2)
        raise RuntimeError(f"Could not connect to postgres: {last_err!r}")

    async def stop(self):
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def is_blocked(self, product_id: str | None) -> bool:
        if not product_id:
            return False
        if self._pool is None:
            await self.start()
        if time.monotonic() - self._last_refresh > self.refresh_interval:
            await self._refresh()
        return product_id in self._cache

    async def _refresh(self, force: bool = False):
        async with self._lock:
            now = time.monotonic()
            if not force and now - self._last_refresh <= self.refresh_interval:
                return
            async with self._pool.acquire() as conn:
                rows = await conn.fetch("SELECT product_id FROM bad_products")
            self._cache = {r["product_id"] for r in rows if r["product_id"]}
            self._last_refresh = time.monotonic()
            print(f"[BAD_PRODUCTS] refreshed, {len(self._cache)} blocked ids")


PG_CONNINFO = os.getenv(
    "PG_CONNINFO",
    "host=postgres port=5432 dbname=shop user=postgres-user password=postgres-pw",
)

app = faust.App(
    "filtered_products",
    broker=_build_broker(),
    broker_credentials=_build_ssl_context(),
    key_type=str,
    topic_allow_declare=False,   # не создавать топики автоматически
    topic_disable_leader=True,   # не создавать <app>-__assignor-__leader
)

products_topic = app.topic("products", key_type=str)

filtered_producer = ProducerObj("filtered_products")
bad_products = BadProductsChecker(PG_CONNINFO)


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

            product_id = data.get("product_id")

            # ── блокировка по product_id через bad_products ──
            if await bad_products.is_blocked(product_id):
                print(f"[SKIP] blocked product_id={product_id}")
                continue

            price = data.get("price") or {}
            stock = data.get("stock") or {}

            flat = {
                "product_id":      product_id,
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