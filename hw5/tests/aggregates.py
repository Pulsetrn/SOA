"""Verify SQL and the manual aggregation endpoint against known ClickHouse input."""
import json
from datetime import date, datetime, timedelta, timezone
from random import randint
from urllib.request import Request, urlopen
from uuid import uuid4

import psycopg

from aggregation.export import BUCKET, s3_client
from aggregation.service import POSTGRES_DSN, calculate, clickhouse

API = "http://aggregation:8000"


def fixture_day():
    for _ in range(20):
        day = date(1980, 1, 1) + timedelta(days=randint(0, 17_000))
        result, = clickhouse(
            """
            SELECT count() AS events FROM movie_events_raw
            WHERE toDate32(timestamp) BETWEEN {day:Date32} - 1 AND {day:Date32} + 7
            FORMAT JSONEachRow
            """,
            day=day,
        )
        if int(result["events"]) == 0:
            return day
    raise AssertionError("Could not find an isolated test date")


def event(day, user_id, kind, progress=None, movie_id="film-a"):
    return {
        "event_id": str(uuid4()),
        "user_id": user_id,
        "movie_id": movie_id,
        "event_type": kind,
        "timestamp": day.isoformat() + " 12:00:00",
        "device_type": "TV",
        "session_id": str(uuid4()),
        "progress_seconds": progress,
    }


def insert(events):
    payload = "\n".join(map(json.dumps, events)).encode()
    clickhouse("INSERT INTO movie_events_raw FORMAT JSONEachRow", data=payload)


def run(day):
    with urlopen(Request(f"{API}/aggregates/{day}", method="POST"), timeout=90) as response:
        assert response.status == 200
        return json.load(response)


def assert_export(day, report, expected):
    with urlopen(Request(f"{API}/exports/{day}", method="POST"), timeout=30) as response:
        archived = json.load(response)
    key = f"daily/{day}/aggregates.json"
    assert archived["uri"] == f"s3://{BUCKET}/{key}"
    client = s3_client()
    listed = client.list_objects_v2(Bucket=BUCKET, Prefix=f"daily/{day}/")
    assert [item["Key"] for item in listed["Contents"]] == [key]
    with client.get_object(Bucket=BUCKET, Key=key)["Body"] as content:
        document = json.load(content)
    assert document["date"] == str(day)
    assert document["calculated_at"] == report["calculated_at"]
    values = {(row["name"], row["dimension"]): row["value"] for row in document["metrics"]}
    assert len(document["metrics"]) == len(expected) and values == expected, document


def assert_stored(day, report, expected):
    calculated_at = datetime.fromisoformat(report["calculated_at"])
    assert report["metrics_written"] == len(expected)
    rows = clickhouse(
        """
        SELECT metric_name, dimension, metric_value, calculated_at
        FROM daily_metrics WHERE metric_date = {day:Date32} FORMAT JSONEachRow
        """,
        day=day,
    )
    assert len(rows) == len(expected), rows
    assert {(row["metric_name"], row["dimension"]): row["metric_value"] for row in rows} == expected
    assert all(
        datetime.fromisoformat(row["calculated_at"]).replace(tzinfo=timezone.utc) == calculated_at
        for row in rows
    )

    with psycopg.connect(POSTGRES_DSN, connect_timeout=3) as connection:
        stored = connection.execute(
            "SELECT metric_name, dimension, metric_value, calculated_at "
            "FROM daily_metrics WHERE metric_date = %s", (day,),
        ).fetchall()
    assert len(stored) == len(expected), stored
    assert {(name, dimension): value for name, dimension, value, _ in stored} == expected
    assert all(timestamp == calculated_at for _, _, _, timestamp in stored)


def main():
    day = fixture_day()
    day1 = day + timedelta(days=1)
    day2 = day + timedelta(days=2)
    day7 = day + timedelta(days=7)
    alice, bob, carol, old_user = (str(uuid4()) for _ in range(4))
    first = event(day, alice, "VIEW_STARTED", 0)
    insert([
        first, first,
        event(day, bob, "VIEW_STARTED", 0, "film-b"),
        event(day, alice, "VIEW_FINISHED", 120),
        event(day, carol, "SEARCHED"),
        event(day - timedelta(days=1), old_user, "VIEW_STARTED", 0),
        event(day1, old_user, "VIEW_STARTED", 0),
        event(day1, alice, "VIEW_STARTED", 0),
        event(day1, alice, "VIEW_STARTED", 0, "film-b"),
        event(day1, bob, "LIKED"),
        event(day2, bob, "VIEW_FINISHED", 180, "film-b"),
        event(day7, bob, "VIEW_STARTED", 0),
    ])
    expected = {
        ("dau", ""): 3,
        ("avg_completed_seconds", ""): 120,
        ("view_conversion", ""): 0.5,
        ("movie_starts", "film-a"): 1,
        ("movie_starts", "film-b"): 1,
        ("retention_cohort_size", ""): 2,
        **{(f"retention_d{offset}", ""): 0 for offset in range(8)},
        ("retention_d0", ""): 1,
        ("retention_d1", ""): 0.5,
        ("retention_d7", ""): 0.5,
    }
    report = run(day)
    assert report["events_processed"] == 4, report
    assert_stored(day, report, expected)
    assert_export(day, report, expected)

    _, immature = calculate(day, day1)
    assert all(
        metric.value is None for metric in immature
        if metric.name in {"retention_d1", "retention_d7"}
    )

    insert([event(day, alice, "VIEW_FINISHED", 180), event(day, alice, "VIEW_FINISHED", 300)])
    repeated = run(day)
    assert repeated["events_processed"] == 6, repeated
    assert repeated["calculated_at"] != report["calculated_at"]
    expected[("view_conversion", "")] = 1.5
    expected[("avg_completed_seconds", "")] = 200
    assert_stored(day, repeated, expected)
    assert_export(day, repeated, expected)

    for check_day, dau, avg in [(day2, 1, 180), (day2 + timedelta(days=1), 0, None)]:
        assert_stored(check_day, run(check_day), {
            ("dau", ""): dau,
            ("avg_completed_seconds", ""): avg,
            ("view_conversion", ""): None,
            ("retention_cohort_size", ""): 0,
            **{(f"retention_d{offset}", ""): None for offset in range(8)},
        })
    print(f"Passed aggregation and S3 overwrite for {day}, including NULL, 150%, D1 and D7")


if __name__ == "__main__":
    main()
