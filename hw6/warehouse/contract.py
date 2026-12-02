import json
import os
from datetime import datetime
from pathlib import Path

from confluent_kafka.schema_registry import SchemaRegistryClient

TOPIC = "warehouse-events"
DLQ_TOPIC = "warehouse-events-dlq"
# JSON escaping and base64 can expand an input record beyond the main topic's limit.
DLQ_MESSAGE_BYTES = 16 * 1024 * 1024
GROUP_ID = "warehouse-state-consumer"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra-1")
ROOT = Path(__file__).resolve().parents[1]


def load_schemas():
    schemas = {}
    for path in sorted((ROOT / "schemas").glob("*-v*.avsc")):
        schema = path.read_text()
        record = json.loads(schema)
        event_name, _, version = path.stem.rpartition("-v")
        event_type = event_name.replace("-", "_").upper()
        subject = f"{TOPIC}-{record['namespace']}.{record['name']}"
        schemas.setdefault(event_type, {})[int(version)] = (subject, schema)
    return schemas


SCHEMAS = load_schemas()


def event_json(event):
    return json.dumps({**event, "timestamp": event["timestamp"].isoformat()})


def event_from_json(payload):
    event = json.loads(payload)
    event["timestamp"] = datetime.fromisoformat(event["timestamp"])
    return event


def schema_registry():
    return SchemaRegistryClient(
        {
            "url": os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
            "timeout": 10,
        }
    )
