import logging
from concurrent.futures import Future

from confluent_kafka import KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .contract import BOOTSTRAP_SERVERS, REGISTRY_URL, SCHEMA, TOPIC, MovieEvent

logger = logging.getLogger("movie_service")


class EventPublisher:
    def __init__(self):
        registry = SchemaRegistryClient({"url": REGISTRY_URL, "timeout": 5})
        self.serializer = AvroSerializer(
            registry, SCHEMA, conf={"auto.register.schemas": False},
        )
        self.producer = Producer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
            "retry.backoff.ms": 100,
            "retry.backoff.max.ms": 1000,
            "delivery.timeout.ms": 20000,
        })

    def publish(self, event: MovieEvent):
        value = self.serializer(
            event.avro_record(), SerializationContext(TOPIC, MessageField.VALUE),
        )
        delivery = Future()

        def on_delivery(error, message):
            if error is None:
                delivery.set_result(message)
            else:
                delivery.set_exception(KafkaException(error))

        self.producer.produce(
            TOPIC, key=event.user_id.encode("utf-8"), value=value, on_delivery=on_delivery,
        )
        while not delivery.done():
            self.producer.poll(0.1)
        message = delivery.result()
        logger.info(
            "published event_id=%s event_type=%s timestamp=%s partition=%s offset=%s",
            event.event_id, event.event_type, event.timestamp.isoformat(),
            message.partition(), message.offset(),
        )
