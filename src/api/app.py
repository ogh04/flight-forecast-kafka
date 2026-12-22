"""The web server: it gives the page (folder web/) and the live data. It only reads.

uvicorn src.api.app:app --port 8000
"""

import json
import logging
import time
from collections.abc import Iterable, Iterator
from pathlib import Path

from confluent_kafka import KafkaException
from fastapi import FastAPI, HTTPException
from fastapi.sse import EventSourceResponse, ServerSentEvent
from fastapi.staticfiles import StaticFiles
from neo4j.exceptions import DriverError, Neo4jError

from src.common.areas import FL_REGIONS, NAMES
from src.common.kafka_io import follow, read_last
from src.common.topics import ALERTS, ANALYTICS, PREDICTIONS
from src.config.settings import settings
from src.db.neo4j_handler import Neo4jHandler
from src.db.reader import FlightReader

log = logging.getLogger("api")

WEB = Path(__file__).parent.parent.parent / "web"
CACHE_SECONDS = 15  # OpenSky gives a new picture every 90 seconds at best
HEARTBEAT_SECONDS = 15

app = FastAPI(title="One hour ahead", description="Live air traffic and forecasts")
_cache: dict = {}


def get_reader() -> FlightReader:
    if "reader" not in _cache:
        _cache["reader"] = FlightReader(Neo4jHandler().driver)
    return _cache["reader"]


def last_24_hours(reader: FlightReader, now: int, forecasts: list[dict]) -> tuple[int, list[dict]]:
    """For each region: the traffic of the last 24 hours, and the forecasts, one value per window.

    The lists are one hour longer than the present, because the forecasts are one hour ahead.
    """
    seconds, horizon = settings.window_seconds, settings.horizon_windows
    current = now - now % seconds
    start = current - 86_400 + seconds
    size = 86_400 // seconds + horizon

    seen = {region: [[] for _ in range(size)] for region in FL_REGIONS}
    for snapshot in reader.traffic_since(start):
        i = (snapshot["time"] - start) // seconds
        if i < size:
            for region in FL_REGIONS:
                seen[region][i].append(snapshot[region])

    forecast = {region: [None] * size for region in FL_REGIONS}
    for message in forecasts:
        i = (message["target_start"] - start) // seconds
        if message["region"] in forecast and 0 <= i < size:
            forecast[message["region"]][i] = message["traffic_forecast"]

    return start, [
        {
            "id": region,
            "name": NAMES[region],
            "box": list(box),
            "actual": [sum(values) / len(values) if values else None for values in seen[region]],
            "forecast": forecast[region],
        }
        for region, box in FL_REGIONS.items()
    ]


def build_live() -> dict:
    reader = get_reader()
    traffic = reader.latest_traffic()
    if traffic is None:
        raise HTTPException(503, "No data yet. The first picture arrives a few seconds after the producer starts.")
    now = traffic["time"]
    start, regions = last_24_hours(reader, now, read_last(PREDICTIONS, 1000))
    return {
        "time": now,
        "start": start,
        "airborne": traffic["airborne"],
        "regions": regions,
        "aircraft": [
            [round(a["latitude"], 3), round(a["longitude"], 3), round(a["heading"] or 0), round(a["speed_kmh"] or 0)]
            for a in reader.aircraft_now(now)
            if not a["on_ground"]
        ],
        "alerts": read_last(ALERTS, 10)[::-1],
    }


@app.get("/api/live")
def live() -> dict:
    """The aircraft in the air now, the last 24 hours and the forecasts."""
    if "live" not in _cache or time.monotonic() - _cache["live"][0] > CACHE_SECONDS:
        try:
            _cache["live"] = (time.monotonic(), build_live())
        except (KafkaException, DriverError, Neo4jError) as error:
            log.error("Live data is not available: %s", error)
            raise HTTPException(503, "Kafka or Neo4j is not available") from error
    return _cache["live"][1]


def events(summaries: Iterator[dict | None]) -> Iterator[ServerSentEvent]:
    """One small event per new picture of the sky. Then the page asks for /api/live."""
    last_sent = time.monotonic()
    for summary in summaries:
        if summary:
            yield ServerSentEvent(event="snapshot", data={"time": summary["time"], "airborne": summary["airborne"]})
        elif time.monotonic() - last_sent > HEARTBEAT_SECONDS:
            yield ServerSentEvent(comment="still here")  # this also discovers a page that was closed
        else:
            continue
        last_sent = time.monotonic()


@app.get("/api/stream", response_class=EventSourceResponse)
def stream() -> Iterable[ServerSentEvent]:
    yield from events(follow(ANALYTICS))


@app.get("/api/evaluation")
def evaluation() -> dict:
    """The score of the live clients, when `docker compose run --rm evaluate` was used."""
    if not settings.results_path.exists():
        raise HTTPException(404, "No evaluation yet. Collect five days of data, then run the evaluation.")
    return json.loads(settings.results_path.read_text(encoding="utf-8"))


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok"}


app.mount("/", StaticFiles(directory=WEB, html=True))
