"""The web server, with a fake database and fake topics. No network."""

import json
import re
from pathlib import Path

import numpy as np
import pytest
from confluent_kafka import KafkaException
from fastapi.testclient import TestClient

from scripts.check_the_tests import BUGS
from src.api import app as api
from src.common.areas import NAMES, STUDY_REGIONS
from src.common.topics import ALERTS, PREDICTIONS

WEB = Path(__file__).parent.parent / "web"
NOW = 1_797_957_754
WINDOW = NOW - NOW % 600


class FakeReader:
    traffic = {"time": NOW, "airborne": 2, "europe": 1, "america": 0, "africa_middle_east": 1}

    def latest_traffic(self):
        return self.traffic

    def traffic_since(self, since):
        half = [{"time": NOW - 60, "europe": 3, "america": 0, "africa_middle_east": 1}]
        return [s for s in [*half, self.traffic] if s["time"] >= since]

    def aircraft_now(self, time):
        flight = {"latitude": 48.85661, "longitude": 2.35222, "heading": None, "speed_kmh": 801.4, "on_ground": False}
        return [flight, flight | {"on_ground": True}]


@pytest.fixture
def topics(monkeypatch):
    content = {
        ALERTS: [{"message": "old"}, {"message": "new"}],
        PREDICTIONS: [
            {"region": "europe", "target_start": WINDOW + 3600, "traffic_forecast": 12.5},
            {"region": "europe", "target_start": WINDOW - 90_000, "traffic_forecast": 1.0},  # too old
        ],
    }
    monkeypatch.setattr(api, "_cache", {"reader": FakeReader()})
    monkeypatch.setattr(api, "read_last", lambda topic, count: content[topic])
    return content


client = TestClient(api.app)


def test_live_data(topics):
    live = client.get("/api/live").json()
    europe = next(r for r in live["regions"] if r["id"] == "europe")
    assert len(europe["actual"]) == len(europe["forecast"]) == 144 + 6
    assert live["start"] + 143 * 600 == WINDOW
    assert europe["actual"][143] == 2  # average of the two pictures of this window
    assert europe["actual"][:143] == [None] * 143  # unknown is not zero
    assert europe["forecast"][149] == 12.5 and europe["forecast"][:149] == [None] * 149
    assert live["aircraft"] == [[48.857, 2.352, 0, 801]]  # only the ones that fly
    assert live["alerts"][0]["message"] == "new"


def test_no_data_yet(topics, monkeypatch):
    monkeypatch.setattr(FakeReader, "traffic", None)
    assert client.get("/api/live").status_code == 503


def test_if_kafka_is_down_the_page_still_opens(topics, monkeypatch):
    def broken(*_):
        raise KafkaException("down")

    monkeypatch.setattr(api, "read_last", broken)
    assert client.get("/api/live").status_code == 503
    assert client.get("/").status_code == 200  # the replay does not need Kafka


def test_one_event_per_new_picture():
    summaries = iter([None, {"time": 5, "airborne": 7, "europe": 3}, None])
    (event,) = list(api.events(summaries))
    assert (event.event, event.data) == ("snapshot", {"time": 5, "airborne": 7})


def test_the_password_files_are_not_served():
    for path in ("/.env", "/../.env", "/%2e%2e/.env", "/../src/config/settings.py"):
        assert client.get(path).status_code == 404


# --- The public page ------------------------------------------------------------


@pytest.fixture(scope="module")
def results():
    return json.loads((WEB / "data" / "results.json").read_text(encoding="utf-8"))


def test_the_page_has_every_region_for_the_whole_day(results):
    regions = {r["id"]: r for r in results["replay"]["regions"]}
    assert set(regions) == set(STUDY_REGIONS)
    for region in regions.values():
        assert region["name"] == NAMES[region["id"]]
        assert len(region["actual"]) == len(region["forecast"]) == 144


def test_every_number_in_the_text_is_the_number_of_the_study(results):
    """The text of the page is written by hand. If the study changes, this test fails."""
    html = (WEB / "index.html").read_text(encoding="utf-8")
    numbers = re.findall(r'data-n="([\w.]+)"(?: data-d="(\d)")?>([\d.]+)<', html)
    assert len(numbers) >= 5
    for path, digits, text in numbers:
        value = results
        for key in path.split("."):
            value = value[int(key)] if isinstance(value, list) else value[key]
        assert text == f"{value:.{digits or 1}f}", path


def test_the_recorded_flights_can_be_read(results):
    """The same steps as decodeFlights in web/map.js."""
    data, position, frames = (WEB / "data" / "flights.bin").read_bytes(), 0, np.zeros(144, int)
    while position < len(data):
        first, count = data[position], data[position + 1]
        assert count >= 2 and first + count <= 144
        frames[first : first + count] += 1
        position += 6 + 2 * (count - 1)
    assert position == len(data)
    assert frames.min() > 4000 and frames.max() < 12_000


def test_the_page_gives_the_real_number_of_bugs():
    text = (WEB / "index.html").read_text(encoding="utf-8")
    assert f"<b>{len(BUGS)} bugs</b>" in text
