"""Run from hw5/ against the running Compose stack. Always restart the stopped broker."""
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from uuid import uuid4

BROKERS = {1: "kafka", 2: "kafka-2", 3: "kafka-3"}


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=30)


def describe(broker):
    description = compose(
        "exec", "-T", broker, "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "localhost:29092", "--describe", "--topic", "movie-events",
    )
    return {
        int(partition): (int(leader), set(map(int, isr.split(","))))
        for partition, leader, isr in re.findall(
            r"Partition: (\d+)\s+Leader: (-?\d+)\s+Replicas: [\d,]+\s+Isr: ([\d,]+)",
            description,
        )
    }


def wait_for(check, timeout=60):
    deadline = time.monotonic() + timeout
    error = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result is not None and result is not False:
                return result
        except subprocess.SubprocessError as failure:
            error = failure
        time.sleep(0.5)
    raise AssertionError(f"Timed out waiting for {check.__name__}") from error


def publish(user, session, event_type):
    event_id = str(uuid4())
    event = {
        "event_id": event_id, "user_id": user, "movie_id": "failover-test",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "device_type": "TV", "session_id": session, "event_type": event_type,
        "progress_seconds": 0 if event_type == "VIEW_STARTED" else 300,
    }
    request = Request("http://localhost:8005/events", json.dumps(event).encode(),
                      {"Content-Type": "application/json"})
    with urlopen(request, timeout=30) as response:
        assert response.status == 201 and json.load(response)["event_id"] == event_id
    return event_id


def published_partition(event_id):
    logs = compose("logs", "--no-color", "movie-service")
    match = re.search(rf"published event_id={event_id} .*partition=(\d+)", logs)
    return int(match[1]) if match else None


def ingested(event_id):
    result = compose(
        "exec", "-T", "clickhouse", "clickhouse-client",
        "--user", "analytics", "--password", "cinema-local", f"--param_id={event_id}",
        "--query", "SELECT count() FROM movie_events_raw WHERE event_id = {id:UUID}",
    )
    return int(result) > 0


def main():
    user = f"failover-{uuid4()}"
    session = str(uuid4())
    first = publish(user, session, "VIEW_STARTED")
    partition = wait_for(lambda: published_partition(first))
    assert wait_for(lambda: ingested(first))
    leader, isr = describe("kafka")[partition]
    assert isr == set(BROKERS)
    failed = BROKERS[leader]
    survivor = next(service for id, service in BROKERS.items() if id != leader)
    try:
        compose("kill", "-s", "SIGKILL", failed)

        def elected():
            elected_leader, remaining = describe(survivor).get(partition, (-1, set()))
            return elected_leader if elected_leader in isr - {leader} and remaining == isr - {leader} else None

        replacement = wait_for(elected)
        second = publish(user, session, "VIEW_FINISHED")
        assert wait_for(lambda: published_partition(second) == partition)
        assert wait_for(lambda: ingested(second))
        print(f"Partition {partition}: leader {leader} → {replacement}; new event reached ClickHouse")
    finally:
        compose("start", failed)
    assert wait_for(lambda: describe(survivor).get(partition, (-1, set()))[1] == isr)
    print(f"Broker {leader} rejoined ISR {sorted(isr)}")


if __name__ == "__main__":
    main()
