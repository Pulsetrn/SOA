import json
import logging
import os
from datetime import date, datetime, timezone
from threading import Event, Lock

import boto3
import psycopg
from botocore.config import Config
from botocore.exceptions import ClientError
from psycopg.rows import dict_row

from .service import POSTGRES_DSN

logger = logging.getLogger("uvicorn.error")
BUCKET = "movie-analytics"
_lock = Lock()


def s3_client():
    return boto3.client(
        "s3", endpoint_url=os.environ["S3_ENDPOINT_URL"], region_name="us-east-1",
        config=Config(connect_timeout=3, read_timeout=10, retries={"total_max_attempts": 1},
                      s3={"addressing_style": "path"}),
    )


def ensure_bucket(client):
    try:
        client.head_bucket(Bucket=BUCKET)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        client.create_bucket(Bucket=BUCKET)


def export_day(day: date, *, automatic: bool = False):
    with _lock, psycopg.connect(POSTGRES_DSN, connect_timeout=3, row_factory=dict_row) as connection:
        rows = connection.execute(
            """
            SELECT metric_name, dimension, metric_value, calculated_at
            FROM daily_metrics WHERE metric_date = %s
            ORDER BY metric_name, dimension
            """,
            (day,),
        ).fetchall()
        if not rows:
            return None

        calculated_at = rows[0]["calculated_at"]
        now = datetime.now(timezone.utc)
        if automatic:
            previous = connection.execute(
                "SELECT source_calculated_at FROM daily_exports WHERE metric_date = %s",
                (day,),
            ).fetchone()
            if previous and previous["source_calculated_at"] == calculated_at:
                return None

        key = f"daily/{day.isoformat()}/aggregates.json"
        document = {
            "date": day.isoformat(),
            "calculated_at": calculated_at.isoformat(),
            "metrics": [
                {"name": row["metric_name"], "dimension": row["dimension"], "value": row["metric_value"]}
                for row in rows
            ],
        }
        client = s3_client()
        ensure_bucket(client)
        client.put_object(
            Bucket=BUCKET, Key=key, ContentType="application/json",
            Body=json.dumps(document, ensure_ascii=False, allow_nan=False).encode(),
        )
        connection.execute(
            """
            INSERT INTO daily_exports (metric_date, source_calculated_at, exported_at)
            VALUES (%s, %s, %s)
            ON CONFLICT (metric_date) DO UPDATE
            SET source_calculated_at = EXCLUDED.source_calculated_at, exported_at = EXCLUDED.exported_at
            """,
            (day, calculated_at, now),
        )
    uri = f"s3://{BUCKET}/{key}"
    logger.info("export_finished date=%s metrics=%s uri=%s", day, len(rows), uri)
    return {"uri": uri, "metrics_exported": len(rows), "calculated_at": calculated_at}


def run_export_schedule(stop: Event, interval: int):
    while not stop.is_set():
        try:
            with psycopg.connect(POSTGRES_DSN, connect_timeout=3) as connection:
                dates = connection.execute(
                    """
                    SELECT m.metric_date
                    FROM daily_metrics m LEFT JOIN daily_exports e USING (metric_date)
                    WHERE m.metric_date < (now() AT TIME ZONE 'UTC')::date
                      AND m.calculated_at IS DISTINCT FROM e.source_calculated_at
                      AND (
                        m.metric_date < (now() AT TIME ZONE 'UTC')::date - 8
                        OR m.calculated_at >= date_trunc('day', now(), 'UTC')
                      )
                    GROUP BY m.metric_date
                    ORDER BY m.metric_date DESC
                    """
                ).fetchall()
            for (day,) in dates:
                if stop.is_set():
                    return
                try:
                    export_day(day, automatic=True)
                except Exception:
                    logger.exception("export_failed date=%s; retry on next schedule", day)
                    break
        except Exception:
            logger.exception("export_schedule_failed; retry on next schedule")
        stop.wait(interval)
