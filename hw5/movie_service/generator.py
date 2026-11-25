import argparse
import logging
import random
import time
from datetime import datetime, timedelta, timezone
from itertools import count, islice
from uuid import uuid4

from confluent_kafka import KafkaException
from confluent_kafka.schema_registry.error import SchemaRegistryError

from .contract import DeviceType, EventType, MovieEvent
from .publisher import EventPublisher


def session():
    user_id = f"demo-user-{random.randint(1, 50)}"
    movie_id = f"demo-movie-{random.randint(1, 12)}"
    device = random.choice(list(DeviceType))
    session_id = str(uuid4())
    duration = random.randint(2400, 7200)
    started = datetime.now(timezone.utc) - timedelta(seconds=duration + 30)
    progress_at_pause = duration // 3

    timeline = [(EventType.VIEW_STARTED, 0, 0)]
    if random.random() < 0.55:
        timeline.insert(0, (EventType.SEARCHED, -10, None))
    if random.random() < 0.45:
        timeline.extend([
            (EventType.VIEW_PAUSED, progress_at_pause, progress_at_pause),
            (EventType.VIEW_RESUMED, progress_at_pause + 20, progress_at_pause),
        ])
    if random.random() < 0.8:
        timeline.append((EventType.VIEW_FINISHED, duration + 20, duration))
        if random.random() < 0.35:
            timeline.append((EventType.LIKED, duration + 25, None))

    for event_type, elapsed, progress in timeline:
        yield MovieEvent(
            event_id=uuid4(), user_id=user_id, movie_id=movie_id, event_type=event_type,
            timestamp=started + timedelta(seconds=elapsed), device_type=device,
            session_id=session_id, progress_seconds=progress,
        )


def main():
    parser = argparse.ArgumentParser(description="Generate synthetic movie sessions")
    parser.add_argument("--sessions", type=int, help="number of sessions (default: continuous)")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between sessions")
    args = parser.parse_args()
    if (args.sessions is not None and args.sessions < 1) or args.interval < 0:
        parser.error("sessions must be positive and interval must be nonnegative")

    publisher = EventPublisher()
    for _ in islice(count(), args.sessions):
        try:
            for event in session():
                publisher.publish(event)
        except (KafkaException, SchemaRegistryError, BufferError):
            logging.exception("Synthetic session interrupted")
            if args.sessions is not None:
                raise
        time.sleep(args.interval)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    main()
