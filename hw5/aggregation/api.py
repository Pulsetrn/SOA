import os
from contextlib import asynccontextmanager
from datetime import date, timedelta
from threading import Event, Thread

from fastapi import FastAPI, HTTPException

from .export import export_day, logger, run_export_schedule
from .service import RETENTION_DAYS, recompute, utc_today

INTERVAL = int(os.environ.get("AGGREGATION_INTERVAL_SECONDS", "900"))
EXPORT_INTERVAL = int(os.environ.get("EXPORT_INTERVAL_SECONDS", "3600"))
if min(INTERVAL, EXPORT_INTERVAL) < 1:
    raise ValueError("Aggregation and export intervals must be positive")


def run_schedule(stop: Event):
    while not stop.is_set():
        today = utc_today()
        for age in range(1, RETENTION_DAYS + 2):
            if stop.is_set():
                return
            try:
                recompute(today - timedelta(days=age))
            except Exception:
                # Each failed date is logged by recompute. Other dates still get processed.
                continue
        stop.wait(INTERVAL)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    stop = Event()
    worker = Thread(target=run_schedule, args=(stop,), daemon=True)
    worker.start()
    exporter = Thread(target=run_export_schedule, args=(stop, EXPORT_INTERVAL), daemon=True)
    exporter.start()
    try:
        yield
    finally:
        stop.set()


app = FastAPI(title="Movie Analytics Aggregation", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/aggregates/{day}")
def recompute_day(day: date):
    if not date(1900, 1, 1) <= day <= utc_today():
        raise HTTPException(status_code=422, detail="Expected a date from 1900-01-01 through today (UTC)")
    try:
        return recompute(day)
    except Exception as error:
        raise HTTPException(status_code=503, detail="Aggregation failed. Retry the same date.") from error


@app.post("/exports/{day}")
def archive_day(day: date):
    if day >= utc_today():
        raise HTTPException(status_code=422, detail="Expected a completed UTC date")
    try:
        result = export_day(day)
    except Exception as error:
        logger.exception("export_failed date=%s", day)
        raise HTTPException(status_code=503, detail="Export failed. Retry the same date.") from error
    if result is None:
        raise HTTPException(status_code=404, detail="No aggregated metrics for this date")
    return result
