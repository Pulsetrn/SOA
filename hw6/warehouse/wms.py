import argparse
from datetime import datetime, timezone
from uuid import UUID, uuid4

from confluent_kafka import KafkaException, Producer
from confluent_kafka.schema_registry import topic_record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .contract import (
    BOOTSTRAP_SERVERS,
    PRODUCT_RECEIVED,
    PRODUCT_RECEIVED_SCHEMA,
    TOPIC,
    schema_registry,
)


def main():
    parser = argparse.ArgumentParser(description="Publish a warehouse event to Kafka")
    commands = parser.add_subparsers(dest="command", required=True)
    receive = commands.add_parser("receive", help="Publish PRODUCT_RECEIVED")
    receive.add_argument("product_id")
    receive.add_argument("zone_id")
    receive.add_argument("quantity", type=int)
    receive.add_argument("--event-id", type=UUID, default=uuid4())
    args = parser.parse_args()

    event = {
        "event_id": str(args.event_id),
        "event_type": PRODUCT_RECEIVED,
        "timestamp": datetime.now(timezone.utc),
        "product_id": args.product_id,
        "zone_id": args.zone_id,
        "quantity": args.quantity,
    }
    encode = AvroSerializer(
        schema_registry(),
        PRODUCT_RECEIVED_SCHEMA,
        conf={
            "auto.register.schemas": False,
            "subject.name.strategy": topic_record_subject_name_strategy,
        },
    )
    value = encode(event, SerializationContext(TOPIC, MessageField.VALUE))
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "enable.idempotence": True,
            "delivery.timeout.ms": 10000,
        }
    )

    def on_delivery(error, message):
        if error:
            raise KafkaException(error)
        print(
            f"Published event_id={args.event_id} partition={message.partition()} offset={message.offset()}"
        )

    producer.produce(TOPIC, key=args.product_id, value=value, on_delivery=on_delivery)
    if producer.flush(12):
        raise TimeoutError("Kafka did not acknowledge the event")


if __name__ == "__main__":
    main()
