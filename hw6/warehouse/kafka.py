from confluent_kafka import KafkaException, Producer

from .contract import BOOTSTRAP_SERVERS


def make_producer(**config):
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "delivery.timeout.ms": 10000,
            **config,
        }
    )


def publish(producer, topic, *, key, value):
    position = None

    def on_delivery(error, message):
        nonlocal position
        if error:
            raise KafkaException(error)
        position = (message.partition(), message.offset())

    producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
    if producer.flush(12) or position is None:
        raise TimeoutError(f"Kafka did not acknowledge the record for {topic}")
    return position
