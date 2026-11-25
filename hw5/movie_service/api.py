import logging
from contextlib import asynccontextmanager
from uuid import UUID

from confluent_kafka import KafkaException
from confluent_kafka.schema_registry.error import SchemaRegistryError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .contract import MovieEvent
from .publisher import EventPublisher

logger = logging.getLogger("movie_service")
logger.setLevel(logging.INFO)
logger.addHandler(logging.StreamHandler())


class PublishedEvent(BaseModel):
    event_id: UUID


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.publisher = EventPublisher()
    yield


app = FastAPI(title="Movie Service", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/events", response_model=PublishedEvent, status_code=201)
def accept_event(event: MovieEvent):
    try:
        app.state.publisher.publish(event)
    except (KafkaException, SchemaRegistryError, BufferError) as error:
        logger.exception("Publication failed event_id=%s", event.event_id)
        raise HTTPException(status_code=503, detail="Event publication unavailable") from error
    return PublishedEvent(event_id=event.event_id)
