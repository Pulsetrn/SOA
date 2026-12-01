import logging
import signal
from threading import Event

from cassandra import DriverException
from cassandra.cluster import NoHostAvailable
from cassandra.connection import ConnectionException
from confluent_kafka import Consumer, KafkaException
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    SerializationError,
)
from httpx import TransportError

from .contract import (
    BOOTSTRAP_SERVERS,
    GROUP_ID,
    TOPIC,
    schema_registry,
)
from .database import open_cluster
from .dlq import DeadLetterQueue
from .domain import InvalidEvent
from .monitoring import ConsumerMetrics, Readiness, start_monitoring
from .storage import Warehouse


def handle_message(message, decode, warehouse, dlq):
    context = SerializationContext(message.topic(), MessageField.VALUE)
    try:
        event = decode(message.value(), context)
    except SchemaRegistryError as error:
        if error.error_code != 40403:
            raise
        dlq.send(message, None, "UNKNOWN_SCHEMA", error)
        return "DeadLetter", None
    except (
        SerializationError,
        EOFError,
        IndexError,
        ValueError,
        OverflowError,
    ) as error:
        dlq.send(message, None, "DESERIALIZATION_ERROR", error)
        return "DeadLetter", None

    try:
        if not isinstance(event, dict):
            raise InvalidEvent("An event must be an Avro record")
        return warehouse.apply(event, message.partition(), message.offset()), event
    except InvalidEvent as error:
        dlq.send(message, event, "VALIDATION_ERROR", error)
        return "DeadLetter", event


def consume(session, stopping, metrics, readiness):
    warehouse = Warehouse(session, on_write_error=metrics.write_errors.inc)
    decode = AvroDeserializer(schema_registry())
    dlq = DeadLetterQueue()
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
        }
    )

    def assigned(_consumer, partitions):
        if partitions:
            readiness.assigned.set()

    def unassigned(_consumer, _partitions):
        readiness.assigned.clear()

    try:
        readiness.session = session
        consumer.subscribe(
            [TOPIC], on_assign=assigned, on_revoke=unassigned, on_lost=unassigned
        )
        logging.info("Subscribed to topic=%s group=%s", TOPIC, GROUP_ID)
        while not stopping.is_set():
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())

            with metrics.duration.time():
                result, event = handle_message(message, decode, warehouse, dlq)
                if result == "Processed":
                    metrics.events.labels(event["event_type"]).inc()
                for partition in consumer.commit(message=message, asynchronous=False):
                    if partition.error:
                        raise KafkaException(partition.error)
            fields = event if isinstance(event, dict) else {}
            logging.info(
                "%s event_id=%s event_type=%s partition=%s offset=%s",
                result,
                fields.get("event_id"),
                fields.get("event_type"),
                message.partition(),
                message.offset(),
            )
    finally:
        readiness.assigned.clear()
        readiness.session = None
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
    metrics = ConsumerMetrics()
    readiness = Readiness()
    server = start_monitoring(metrics, readiness)
    try:
        while not stopping.is_set():
            try:
                with open_cluster() as cluster:
                    consume(cluster.connect(), stopping, metrics, readiness)
            except (
                DriverException,
                NoHostAvailable,
                ConnectionException,
                KafkaException,
                SchemaRegistryError,
                TransportError,
                TimeoutError,
            ):
                logging.exception("Consumer will reconnect from the committed offset")
                stopping.wait(2)
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
