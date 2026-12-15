import os
import json
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from confluent_kafka.schema_registry.json_schema import JSONSerializer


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


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered message to topic {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")


def error_callback(err):
    print('Something went wrong: {}'.format(err))


def to_dict(obj, ctx=None):
    if isinstance(obj, (str, bytes)):
        return json.loads(obj)
    return obj


PRODUCT_SCHEMA_STR = json.dumps(
    json.loads(Path("StreamReader/json-shema.json").read_text(encoding="utf-8")),
    separators=(",", ":"),
)


class ProducerObj(Producer):
    def __init__(self, topic):
        self.topic = topic
        self.subject = self.topic + "-value"

        bootstrap_servers = os.getenv(
            "KAFKA_PRODUCER_BROKERS",
            "localhost:9094,localhost:9095,localhost:9096",
        )
        self.schema_registry_url = os.getenv(
            "SCHEMA_REGISTRY_URL", "http://localhost:8081"
        )

        producer_conf = {
            "bootstrap.servers": bootstrap_servers,
            "error_cb": error_callback,
            **_ssl_config(),           # ← NEW: добавляем SSL
        }
        super().__init__(producer_conf)

    def init_shema(self):
        self.schema_registry_client = SchemaRegistryClient({"url": self.schema_registry_url})
        try:
            latest = self.schema_registry_client.get_latest_version(self.subject)
            print(f"Schema is already registered for {self.subject}:\n{latest.schema.schema_str}")
        except Exception:
            schema_object = Schema(PRODUCT_SCHEMA_STR, "JSON")
            schema_id = self.schema_registry_client.register_schema(self.subject, schema_object)
            print(f"Registered schema for {self.subject} with id: {schema_id}")

    def send_message(self, message):
        json_serializer = JSONSerializer(PRODUCT_SCHEMA_STR, self.schema_registry_client, to_dict)
        context = SerializationContext(self.topic, MessageField.VALUE)
        serialized_value = json_serializer(message, context)
        self.produce(
            self.topic,
            key=str(uuid4()),
            value=serialized_value,
            headers=[("myTestHeader", b"header values are binary")],
            callback=delivery_report,
        )
        self.flush()

    def send_message_no_schema(self, message):
        if isinstance(message, str):
            serialized_value = message.encode("utf-8")
        else:
            serialized_value = json.dumps(message, ensure_ascii=False).encode("utf-8")
        self.produce(
            self.topic,
            key=str(uuid4()),
            value=serialized_value,
            headers=[("myTestHeader", b"header values are binary")],
            callback=delivery_report,
        )
        self.flush()