import json
import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from threading import Lock
from time import monotonic, sleep
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import psycopg

logger = logging.getLogger("uvicorn.error")
CLICKHOUSE_URL = os.environ.get("CLICKHOUSE_URL", "http://clickhouse:8123")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "analytics")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "cinema-local")
POSTGRES_DSN = os.environ["POSTGRES_DSN"]
DAILY_SQL = Path(__file__).with_name("daily.sql").read_text()
RETENTION_SQL = Path(__file__).with_name("retention.sql").read_text()
RETENTION_DAYS = 7
_cycle_lock = Lock()


@dataclass(frozen=True)
class Metric:
    name: str
    value: float | None
    dimension: str = ""


def utc_today() -> date:
    return datetime.now(timezone.utc).date()


def clickhouse(sql: str, *, day: date | None = None, data: bytes = b"") -> list[dict]:
    params = {"query": sql}
    if day is not None:
        params["param_day"] = day.isoformat()
    request = Request(
        f"{CLICKHOUSE_URL}/?{urlencode(params)}",
        data=data,
        headers={"X-ClickHouse-User": CLICKHOUSE_USER, "X-ClickHouse-Key": CLICKHOUSE_PASSWORD},
    )
    with urlopen(request, timeout=30) as response:
        return [json.loads(line) for line in response if line.strip()]


def calculate(day: date, today: date) -> tuple[int, list[Metric]]:
    rows = clickhouse(DAILY_SQL + "\nFORMAT JSONEachRow", day=day)
    total = next(row for row in rows if row["totals"] == 1)
    starts = int(total["starts"])
    metrics = [
        Metric("dau", int(total["dau"])),
        Metric("avg_completed_seconds", total["avg_completed_seconds"]),
        Metric("view_conversion", int(total["finishes"]) / starts if starts else None),
    ]
    metrics.extend(
        Metric("movie_starts", int(row["starts"]), row["movie_id"])
        for row in rows if not row["totals"] and int(row["starts"]) > 0
    )

    cohort, = clickhouse(RETENTION_SQL + "\nFORMAT JSONEachRow", day=day)
    cohort_size = int(cohort["cohort_size"])
    metrics.append(Metric("retention_cohort_size", cohort_size))
    for offset in range(RETENTION_DAYS + 1):
        observed = offset == 0 or day + timedelta(days=offset) < today
        value = int(cohort["returned"][offset]) / cohort_size if observed and cohort_size else None
        metrics.append(Metric(f"retention_d{offset}", value))
    return int(total["event_count"]), metrics


def save_clickhouse(day: date, calculated_at: datetime, metrics: list[Metric]):
    # One staged snapshot per run. Readers see the entire old or new daily partition.
    clickhouse("TRUNCATE TABLE daily_metrics_staging")
    timestamp = calculated_at.replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
    payload = "\n".join(
        json.dumps({
            "metric_date": day.isoformat(),
            "metric_name": metric.name,
            "dimension": metric.dimension,
            "metric_value": metric.value,
            "calculated_at": timestamp,
        }, allow_nan=False)
        for metric in metrics
    )
    clickhouse("INSERT INTO daily_metrics_staging FORMAT JSONEachRow", data=payload.encode())
    clickhouse(
        "ALTER TABLE daily_metrics REPLACE PARTITION {day:Date32} FROM daily_metrics_staging",
        day=day,
    )


def save_postgres(day: date, calculated_at: datetime, metrics: list[Metric]):
    for attempt in range(1, 4):
        try:
            with psycopg.connect(POSTGRES_DSN, connect_timeout=3) as connection:
                with connection.cursor() as cursor:
                    cursor.executemany(
                        """
                        INSERT INTO daily_metrics
                            (metric_date, metric_name, dimension, metric_value, calculated_at)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (metric_date, metric_name, dimension) DO UPDATE
                        SET metric_value = EXCLUDED.metric_value,
                            calculated_at = EXCLUDED.calculated_at
                        """,
                        [(day, m.name, m.dimension, m.value, calculated_at) for m in metrics],
                    )
                    cursor.execute(
                        "DELETE FROM daily_metrics WHERE metric_date = %s AND calculated_at <> %s",
                        (day, calculated_at),
                    )
            return
        except psycopg.OperationalError as error:
            logger.warning("postgres_write_failed date=%s attempt=%s error=%s", day, attempt, error)
            if attempt == 3:
                raise
            sleep(2 ** (attempt - 1))


def recompute(day: date) -> dict:
    # The local Compose deployment has one service process. Serialize scheduled and manual runs.
    with _cycle_lock:
        today = utc_today()
        started = monotonic()
        event_count = 0
        logger.info("aggregation_started date=%s", day)
        try:
            event_count, metrics = calculate(day, today)
            calculated_at = datetime.now(timezone.utc)
            save_clickhouse(day, calculated_at, metrics)
            save_postgres(day, calculated_at, metrics)
        except Exception:
            logger.exception(
                "aggregation_failed date=%s events=%s duration_seconds=%.3f",
                day, event_count, monotonic() - started,
            )
            raise
        duration = round(monotonic() - started, 3)
        logger.info(
            "aggregation_finished date=%s events=%s metrics=%s duration_seconds=%.3f",
            day, event_count, len(metrics), duration,
        )
        return {
            "date": day, "calculated_at": calculated_at, "events_processed": event_count,
            "metrics_written": len(metrics), "duration_seconds": duration,
        }
