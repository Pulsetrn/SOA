import os
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient

TOPIC = "warehouse-events"
GROUP_ID = "warehouse-state-consumer"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra-1")
ROOT = Path(__file__).resolve().parents[1]

PRODUCT_RECEIVED = "PRODUCT_RECEIVED"
PRODUCT_RECEIVED_SUBJECT = f"{TOPIC}-warehouse.ProductReceived"
PRODUCT_RECEIVED_SCHEMA = (ROOT / "schemas/product-received-v1.avsc").read_text()


def schema_registry():
    return SchemaRegistryClient(
        {
            "url": os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
            "timeout": 10,
        }
    )
