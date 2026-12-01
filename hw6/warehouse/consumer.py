import json
import logging
import signal
from threading import Event
from uuid import UUID

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .contract import (
    BOOTSTRAP_SERVERS,
    CASSANDRA_HOST,
    GROUP_ID,
    TOPIC,
    schema_registry,
)


def consume(session, stopping):
    insert = session.prepare("""
        INSERT INTO warehouse.received_events
        (event_id, event_type, event_time, payload, kafka_partition, kafka_offset)
        VALUES (?, ?, ?, ?, ?, ?)
    """)
    insert.consistency_level = ConsistencyLevel.QUORUM
    decode = AvroDeserializer(schema_registry())
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        consumer.subscribe([TOPIC])
        logging.info("Subscribed to topic=%s group=%s", TOPIC, GROUP_ID)
        while not stopping.is_set():
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            event = decode(
                message.value(),
                SerializationContext(message.topic(), MessageField.VALUE),
            )
            event_id = UUID(event["event_id"])
            timestamp = event["timestamp"]
            payload = json.dumps({**event, "timestamp": timestamp.isoformat()})
            session.execute(
                insert,
                (
                    event_id,
                    event["event_type"],
                    timestamp,
                    payload,
                    message.partition(),
                    message.offset(),
                ),
            )

            for partition in consumer.commit(message=message, asynchronous=False):
                if partition.error:
                    raise KafkaException(partition.error)
            logging.info(
                "Processed event_id=%s event_type=%s partition=%s offset=%s",
                event_id,
                event["event_type"],
                message.partition(),
                message.offset(),
            )
    finally:
        consumer.close()


def main():
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    stopping = Event()

    def request_shutdown(_signum, _frame):
        stopping.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)
    with Cluster([CASSANDRA_HOST], protocol_version=4) as cluster:
        consume(cluster.connect(), stopping)


if __name__ == "__main__":
    main()
