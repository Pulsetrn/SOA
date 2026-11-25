import logging

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

from .contract import BOOTSTRAP_SERVERS, REGISTRY_URL, SCHEMA, SUBJECT, TOPIC


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    future = admin.create_topics(
        [NewTopic(TOPIC, num_partitions=3, replication_factor=1)],
        request_timeout=25,
    )[TOPIC]
    try:
        future.result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise

    topic = admin.list_topics(topic=TOPIC, timeout=10).topics[TOPIC]
    if topic.error is not None or len(topic.partitions) < 3:
        raise RuntimeError(f"Topic {TOPIC} must be available with at least three partitions")

    registry = SchemaRegistryClient({"url": REGISTRY_URL, "timeout": 10})
    schema = Schema(SCHEMA, "AVRO")
    registry.register_schema(SUBJECT, schema)
    registered = registry.lookup_schema(SUBJECT, schema)
    logging.info(
        "topic=%s partitions=%s subject=%s version=%s schema_id=%s",
        TOPIC, len(topic.partitions), SUBJECT, registered.version, registered.schema_id,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
