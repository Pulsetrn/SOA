"""Black-box HTTP → Kafka → ClickHouse integration test."""
import json
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

MOVIE_API = "http://movie-service:8000/events"
CLICKHOUSE = "http://clickhouse:8123"


def post(event):
    request = Request(
        MOVIE_API,
        data=json.dumps(event).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=20) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        with error:
            return error.code, json.load(error)


def stored_events(event_ids):
    where = ", ".join(f"'{event_id}'" for event_id in event_ids)
    query = f"SELECT * FROM movie_events_raw WHERE event_id IN ({where}) FORMAT JSONEachRow"
    request = Request(
        f"{CLICKHOUSE}/?{urlencode({'query': query})}",
        headers={"X-ClickHouse-User": "analytics", "X-ClickHouse-Key": "cinema-local"},
    )
    with urlopen(request, timeout=5) as response:
        return {row["event_id"]: row for row in map(json.loads, response)}


def main():
    started = {
        "event_id": str(uuid4()),
        "user_id": f"test-{uuid4()}",
        "movie_id": "test-movie",
        "event_type": "VIEW_STARTED",
        "timestamp": "2026-04-01T15:30:00.123+03:00",
        "device_type": "TV",
        "session_id": str(uuid4()),
        "progress_seconds": 0,
    }
    liked = {
        **started,
        "event_id": str(uuid4()),
        "event_type": "LIKED",
        "timestamp": "2026-04-01T15:32:00.456+03:00",
        "progress_seconds": None,
    }
    invalid = {**started, "event_id": str(uuid4()), "progress_seconds": None}
    status, body = post(invalid)
    assert status == 422, (status, body)

    for event in (started, liked):
        status, body = post(event)
        assert (status, body) == (201, {"event_id": event["event_id"]}), (status, body)

    expected = {
        started["event_id"]: {**started, "timestamp": "2026-04-01 12:30:00.123"},
        liked["event_id"]: {**liked, "timestamp": "2026-04-01 12:32:00.456"},
    }
    ids = [*expected, invalid["event_id"]]
    deadline = time.monotonic() + 45
    while True:
        observed = stored_events(ids)
        if len(observed) >= len(expected) or time.monotonic() >= deadline:
            assert observed == expected, {"expected": expected, "observed": observed}
            break
        time.sleep(0.5)
    print(f"Passed HTTP → Kafka → ClickHouse for {', '.join(expected)}")


if __name__ == "__main__":
    main()
