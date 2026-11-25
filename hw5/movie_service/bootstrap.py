import logging
from time import monotonic, sleep

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

from .contract import BOOTSTRAP_SERVERS, REGISTRY_URL, SCHEMA, SUBJECT, TOPIC


def ensure_topic(admin):
    spec = NewTopic(
        TOPIC, num_partitions=3, replication_factor=3,
        config={"min.insync.replicas": "2"},
    )
    deadline = monotonic() + 40
    while True:
        try:
            admin.create_topics([spec], request_timeout=10)[TOPIC].result()
            break
        except KafkaException as error:
            kafka_error = error.args[0]
            if kafka_error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                break
            if monotonic() >= deadline or not (
                kafka_error.retriable()
                or kafka_error.code() in {
                    KafkaError.INVALID_REPLICATION_FACTOR, KafkaError._TIMED_OUT,
                    KafkaError.REQUEST_TIMED_OUT,
                }
            ):
                raise
            logging.warning("Waiting to create %s: %s", TOPIC, kafka_error)
            sleep(1)

    # Creation is acknowledged by the controller before every broker sees the topic.
    while monotonic() < deadline:
        topic = admin.list_topics(topic=TOPIC, timeout=5).topics.get(TOPIC)
        if topic and topic.error is None and len(topic.partitions) >= 3:
            if all(partition.leader >= 0 for partition in topic.partitions.values()):
                return topic
        sleep(0.5)
    raise RuntimeError(f"Topic {TOPIC} must be available with at least three partitions and leaders")


def main():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = ensure_topic(admin)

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
