import logging

from cassandra.cluster import Cluster
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema

from .contract import (
    BOOTSTRAP_SERVERS,
    CASSANDRA_HOST,
    DLQ_MESSAGE_BYTES,
    DLQ_TOPIC,
    ROOT,
    SCHEMAS,
    TOPIC,
    schema_registry,
)
from .storage import Warehouse


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    with Cluster([CASSANDRA_HOST], protocol_version=4) as cluster:
        session = cluster.connect()
        for migration in sorted((ROOT / "migrations").glob("*.cql")):
            session.execute(migration.read_text(), timeout=30)
            logging.info("Applied migration %s", migration.name)
        warehouse = Warehouse(session)
        restored = warehouse.backfill_archived_events()
        if restored:
            logging.info("Projected %s previously archived events", restored)
        initialized = warehouse.backfill_watermarks()
        if initialized:
            logging.info("Initialized event watermarks for %s entities", initialized)

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topics = [
        NewTopic(TOPIC, num_partitions=1, replication_factor=1),
        NewTopic(
            DLQ_TOPIC,
            num_partitions=1,
            replication_factor=1,
            config={"max.message.bytes": str(DLQ_MESSAGE_BYTES)},
        ),
    ]
    for creation in admin.create_topics(topics, request_timeout=15).values():
        try:
            creation.result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise

    metadata = admin.list_topics(timeout=10).topics.get(TOPIC)
    if metadata is None or metadata.error or len(metadata.partitions) != 1:
        raise RuntimeError(f"{TOPIC} must have exactly one partition")

    registry = schema_registry()
    for subject, schema in SCHEMAS.values():
        registry.set_compatibility(subject, "BACKWARD")
        schema_id = registry.register_schema(subject, Schema(schema, "AVRO"))
        logging.info(
            "Topic %s ready, subject=%s schema_id=%s", TOPIC, subject, schema_id
        )


if __name__ == "__main__":
    main()
