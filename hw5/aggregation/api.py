import os
from contextlib import asynccontextmanager
from datetime import date, timedelta
from threading import Event, Thread

from fastapi import FastAPI, HTTPException

from .service import RETENTION_DAYS, recompute, utc_today

INTERVAL = int(os.environ.get("AGGREGATION_INTERVAL_SECONDS", "900"))
if INTERVAL < 1:
    raise ValueError("AGGREGATION_INTERVAL_SECONDS must be positive")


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
