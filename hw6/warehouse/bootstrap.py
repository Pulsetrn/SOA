import logging

from cassandra.cluster import Cluster
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema

from .contract import (
    BOOTSTRAP_SERVERS,
    CASSANDRA_HOST,
    PRODUCT_RECEIVED_SCHEMA,
    PRODUCT_RECEIVED_SUBJECT,
    ROOT,
    TOPIC,
    schema_registry,
)


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )

    with Cluster([CASSANDRA_HOST], protocol_version=4) as cluster:
        session = cluster.connect()
        for migration in sorted((ROOT / "migrations").glob("*.cql")):
            session.execute(migration.read_text(), timeout=30)
            logging.info("Applied migration %s", migration.name)

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = NewTopic(TOPIC, num_partitions=1, replication_factor=1)
    try:
        admin.create_topics([topic], request_timeout=15)[TOPIC].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    registry = schema_registry()
    registry.set_compatibility(PRODUCT_RECEIVED_SUBJECT, "BACKWARD")
    schema = Schema(PRODUCT_RECEIVED_SCHEMA, "AVRO")
    schema_id = registry.register_schema(PRODUCT_RECEIVED_SUBJECT, schema)
    logging.info(
        "Topic %s ready, subject=%s schema_id=%s",
        TOPIC,
        PRODUCT_RECEIVED_SUBJECT,
        schema_id,
    )


if __name__ == "__main__":
    main()
