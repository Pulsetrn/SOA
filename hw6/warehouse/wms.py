import argparse
from datetime import datetime, timezone
from uuid import UUID, uuid4

from confluent_kafka import KafkaException, Producer
from confluent_kafka.schema_registry import topic_record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .contract import (
    BOOTSTRAP_SERVERS,
    SCHEMAS,
    TOPIC,
    schema_registry,
)

COMMANDS = {
    "receive": ("PRODUCT_RECEIVED", ("product_id", "zone_id", "quantity")),
    "ship": ("PRODUCT_SHIPPED", ("product_id", "zone_id", "quantity")),
    "move": ("PRODUCT_MOVED", ("product_id", "from_zone_id", "to_zone_id", "quantity")),
    "reserve": ("PRODUCT_RESERVED", ("product_id", "zone_id", "quantity")),
    "release": ("PRODUCT_RELEASED", ("product_id", "zone_id", "quantity")),
    "count": ("INVENTORY_COUNTED", ("product_id", "zone_id", "counted_quantity")),
    "order-create": ("ORDER_CREATED", ("order_id",)),
    "order-complete": ("ORDER_COMPLETED", ("order_id",)),
}


def parse_item(value):
    fields = value.split(":")
    if len(fields) not in {2, 3}:
        raise argparse.ArgumentTypeError("Use PRODUCT_ID:QUANTITY[:ZONE_ID]")
    try:
        units = int(fields[1])
    except ValueError as error:
        raise argparse.ArgumentTypeError("Item quantity must be an integer") from error
    return {
        "product_id": fields[0],
        "quantity": units,
        "zone_id": fields[2] if len(fields) == 3 else None,
    }


def parse_timestamp(value):
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError("Use an ISO 8601 timestamp") from error
    if timestamp.tzinfo is None:
        raise argparse.ArgumentTypeError("Timestamp must include a timezone")
    return timestamp


def publish(event):
    _, schema = SCHEMAS[event["event_type"]]
    encode = AvroSerializer(
        schema_registry(),
        schema,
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
    position = None

    def on_delivery(error, message):
        nonlocal position
        if error:
            raise KafkaException(error)
        position = (message.partition(), message.offset())

    producer.produce(
        TOPIC,
        key=event.get("product_id", event.get("order_id")),
        value=value,
        on_delivery=on_delivery,
    )
    if producer.flush(12) or position is None:
        raise TimeoutError("Kafka did not acknowledge the event")
    return position


def main():
    parser = argparse.ArgumentParser(description="Publish a warehouse event to Kafka")
    commands = parser.add_subparsers(required=True)
    for name, (event_type, fields) in COMMANDS.items():
        command = commands.add_parser(name, help=f"Publish {event_type}")
        command.set_defaults(event_type=event_type)
        for field in fields:
            command.add_argument(field, type=int if field.endswith("quantity") else str)
        if name == "order-create":
            command.add_argument(
                "items", nargs="+", type=parse_item, metavar="PRODUCT:QTY[:ZONE]"
            )
        command.add_argument("--event-id", type=UUID)
        command.add_argument("--timestamp", type=parse_timestamp)

    event = vars(parser.parse_args())
    event["event_id"] = str(event["event_id"] or uuid4())
    event["timestamp"] = event["timestamp"] or datetime.now(timezone.utc)
    partition, offset = publish(event)
    print(
        f"Published event_id={event['event_id']} partition={partition} offset={offset}"
    )


if __name__ == "__main__":
    main()
