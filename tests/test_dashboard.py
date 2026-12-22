"""Open the dashboard for real (without a browser) with a fake database and fake topics."""

import json
import time
from pathlib import Path

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from src.common import kafka_io
from src.common.topics import ALERTS, GLOBAL_MODEL, PREDICTIONS
from src.config.settings import settings
from src.consumers.analytics_consumer import summarise
from src.db import neo4j_handler, reader

DASHBOARD = str(Path(__file__).parent.parent / "visualization" / "dashboard.py")


@pytest.fixture
def sky(snapshot, monkeypatch, tmp_path):
    """The real sample, moved to the present. A test can change the parts before opening the page."""
    now = int(time.time()) - 120
    summary = {k: v for k, v in summarise(now, snapshot.flights).items() if k != "top_countries"}
    aircraft = [
        {
            "callsign": f["callsign"],
            "country": f["origin_country"],
            "latitude": f["latitude"],
            "longitude": f["longitude"],
            "altitude_m": f["altitude"],
            "speed_kmh": f["velocity"],
            "on_ground": f["on_ground"],
        }
        for f in snapshot.flights
    ]
    parts = {"traffic": summary, "aircraft": aircraft, "topics": {}}

    class FakeReader:
        def __init__(self, driver):
            pass

        def latest_traffic(self):
            return parts["traffic"]

        def traffic_since(self, since):
            return [parts["traffic"]]

        def aircraft_now(self, time, box):
            return [a for a in parts["aircraft"] if box.contains(a["latitude"], a["longitude"])]

    class FakeHandler:
        driver = None

    def read_last(topic, count):
        if isinstance(parts["topics"], Exception):
            raise parts["topics"]
        return parts["topics"].get(topic, [])

    monkeypatch.setattr(reader, "FlightReader", FakeReader)
    monkeypatch.setattr(neo4j_handler, "Neo4jHandler", FakeHandler)
    monkeypatch.setattr(kafka_io, "read_last", read_last)
    monkeypatch.setattr(settings, "results_path", tmp_path / "evaluation.json")
    st.cache_data.clear()
    st.cache_resource.clear()
    return parts


def open_page() -> AppTest:
    page = AppTest.from_file(DASHBOARD, default_timeout=30).run()
    assert not page.exception
    return page


def texts(elements) -> str:
    return " | ".join(str(e.value) for e in elements)


def test_first_day_there_is_flight_data_but_no_model(sky):
    page = open_page()
    assert not page.error
    assert page.metric[0].value == str(sky["traffic"]["airborne"])
    assert "Live" in page.caption[0].value
    assert "has not published a model" in texts(page.info)
    assert "No prediction yet" in texts(page.info)
    assert "No evaluation yet" in texts(page.warning)


def test_everything_is_running(sky):
    sky["topics"] = {
        ALERTS: [{"time": 100, "severity": "HIGH", "callsign": "TEST1", "message": "Code 7700: emergency"}],
        GLOBAL_MODEL: [{"round": 12, "clients": {"europe": 400, "america": 380}}],
        PREDICTIONS: [
            {"region": "europe", "busy_probability": p, "traffic_now": 3000, "busy_limit": 2900}
            | {"target_start": 100, "model_round": 12}
            for p in (0.2, 0.8)
        ],
    }
    refused = {"status": "refused", "reason": "not enough data"}
    scores = {"federated": 0.8, "region_alone": 0.79, "centralized": 0.82, "rule_same_as_now": 0.75}
    scores |= {"rule_same_hour_yesterday": 0.78, "rule_always_the_same": 0.5}
    settings.results_path.write_text(
        json.dumps(
            {
                "created_at": "2027-01-10T10:00:00+00:00",
                "regions": {"europe": {"status": "ok", "balanced_accuracy": scores}, "america": refused},
            }
        )
    )
    page = open_page()
    assert not page.error
    assert "80%" in [m.value for m in page.metric]  # only the newest prediction is shown
    assert "20%" not in [m.value for m in page.metric]
    assert "America: no score, not enough data." in texts(page.warning)


def test_old_data_is_not_shown_as_live(sky):
    sky["traffic"]["time"] -= 86_400
    page = open_page()
    assert "Old data" in texts(page.warning)


def test_kafka_down_does_not_hide_the_map(sky):
    sky["topics"] = ConnectionError("Kafka is down")
    page = open_page()
    assert "Kafka is down" in texts(page.error)
    assert page.metric[0].value == str(sky["traffic"]["airborne"])


def test_empty_database(sky):
    sky["traffic"] = None
    assert "No data yet" in texts(open_page().info)
