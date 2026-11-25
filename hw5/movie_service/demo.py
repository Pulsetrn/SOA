"""Publish repeat viewership over 12 completed UTC days and refresh the dashboard data."""
import json
import random
import time
from datetime import datetime, time as clock_time, timedelta, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

from .contract import DeviceType, EventType, MovieEvent
from .publisher import EventPublisher


def main():
    today = datetime.now(timezone.utc).date()
    first_day = today - timedelta(days=12)
    demo_id = f"demo-{uuid4()}"
    randomizer = random.Random(72)
    publisher = EventPublisher()
    count = 0

    for cohort in range(12):
        for user in range(8):
            user_id = f"{demo_id}-{cohort}-{user}"
            device = randomizer.choice(list(DeviceType))
            for age in range(12 - cohort):
                if age and randomizer.random() >= 0.55 / (1 + age / 4):
                    continue
                day = first_day + timedelta(days=cohort + age)
                started = datetime.combine(day, clock_time(17, user), timezone.utc)
                common = {
                    "user_id": user_id, "session_id": str(uuid4()), "device_type": device,
                    "movie_id": randomizer.choices(
                        ["film-orbit", "film-harbor", "film-echo", "film-signal"], [4, 3, 2, 1],
                    )[0],
                }
                publisher.publish(MovieEvent(
                    **common, event_id=uuid4(), timestamp=started,
                    event_type=EventType.VIEW_STARTED, progress_seconds=0,
                ))
                count += 1
                if randomizer.random() < 0.45 + 0.1 * ((cohort + age) % 5):
                    duration = randomizer.randint(3000, 6000)
                    publisher.publish(MovieEvent(
                        **common, event_id=uuid4(), timestamp=started + timedelta(seconds=duration),
                        event_type=EventType.VIEW_FINISHED, progress_seconds=duration,
                    ))
                    count += 1

    params = urlencode({
        "query": "SELECT uniqExact(event_id) FROM movie_events_raw WHERE startsWith(user_id, {prefix:String})",
        "param_prefix": demo_id,
    })
    request = Request(
        f"http://clickhouse:8123/?{params}",
        headers={"X-ClickHouse-User": "analytics", "X-ClickHouse-Key": "cinema-local"},
    )
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        with urlopen(request, timeout=5) as response:
            if int(response.read()) == count:
                break
        time.sleep(0.5)
    else:
        raise RuntimeError(f"ClickHouse did not ingest all {count} events for {demo_id}")

    for offset in range(12):
        day = first_day + timedelta(days=offset)
        with urlopen(Request(f"http://aggregation:8000/aggregates/{day}", method="POST"), timeout=90) as response:
            print(json.load(response))
    day = today - timedelta(days=1)
    with urlopen(Request(f"http://aggregation:8000/exports/{day}", method="POST"), timeout=30) as response:
        print(json.load(response))
    print(f"Grafana ready: {count} synthetic events over 12 days")


if __name__ == "__main__":
    main()
