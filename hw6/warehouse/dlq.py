import json
from base64 import b64encode
from datetime import datetime, timezone

from .contract import DLQ_MESSAGE_BYTES, DLQ_TOPIC
from .kafka import make_producer, publish


def encode_value(value):
    if value is not None:
        return b64encode(value).decode("ascii")
    return None


def json_value(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bytes):
        return {"base64": encode_value(value)}
    return str(value)


class DeadLetterQueue:
    def __init__(self):
        self.producer = make_producer(**{"message.max.bytes": DLQ_MESSAGE_BYTES})

    def send(self, message, event, code, error):
        topic, partition, offset = (
            message.topic(),
            message.partition(),
            message.offset(),
        )
        record = {
            "original_event": event,
            "original_value_base64": encode_value(message.value()),
            "error_reason": str(error) or type(error).__name__,
            "error_code": code,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {
                "topic": topic,
                "partition": partition,
                "offset": offset,
            },
        }
        value = json.dumps(record, default=json_value, ensure_ascii=False).encode(
            "utf-8"
        )
        publish(
            self.producer, DLQ_TOPIC, key=f"{topic}:{partition}:{offset}", value=value
        )
