import os
from datetime import datetime, timezone
from enum import StrEnum
from pathlib import Path
from typing import Annotated
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

TOPIC = "movie-events"
SUBJECT = f"{TOPIC}-value"
BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SCHEMA = (Path(__file__).resolve().parents[1] / "schemas/movie-event-v1.avsc").read_text()
MIN_TIMESTAMP = datetime(1900, 1, 1, tzinfo=timezone.utc)
MAX_TIMESTAMP = datetime(2299, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)
Identifier = Annotated[str, Field(min_length=1)]
ProgressSeconds = Annotated[int, Field(strict=True, ge=0, le=2_147_483_647)]


class EventType(StrEnum):
    VIEW_STARTED = "VIEW_STARTED"
    VIEW_FINISHED = "VIEW_FINISHED"
    VIEW_PAUSED = "VIEW_PAUSED"
    VIEW_RESUMED = "VIEW_RESUMED"
    LIKED = "LIKED"
    SEARCHED = "SEARCHED"


class DeviceType(StrEnum):
    MOBILE = "MOBILE"
    DESKTOP = "DESKTOP"
    TV = "TV"
    TABLET = "TABLET"


class MovieEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    user_id: Identifier
    movie_id: Identifier
    event_type: EventType
    timestamp: AwareDatetime
    device_type: DeviceType
    session_id: Identifier
    progress_seconds: ProgressSeconds | None = None

    @model_validator(mode="after")
    def check_event(self):
        utc_timestamp = self.timestamp.astimezone(timezone.utc)
        if not MIN_TIMESTAMP <= utc_timestamp <= MAX_TIMESTAMP:
            raise ValueError("timestamp is outside the supported ClickHouse range")
        self.timestamp = utc_timestamp.replace(
            microsecond=utc_timestamp.microsecond // 1000 * 1000,
        )
        is_view = self.event_type.value.startswith("VIEW_")
        if is_view != (self.progress_seconds is not None):
            raise ValueError("progress_seconds must be set for viewing events only")
        return self

    def avro_record(self):
        record = self.model_dump(mode="json")
        record["timestamp"] = self.timestamp
        return record
