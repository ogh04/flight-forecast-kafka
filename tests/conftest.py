import json
import os
from pathlib import Path

import pytest

# The tests must never read the real .env file or reach a real server.
os.environ.update(NEO4J_PASSWORD="not-used", OPENSKY_CLIENT_ID="", OPENSKY_CLIENT_SECRET="")

from src.producers.flight_producer import Snapshot, parse_state  # noqa: E402

SAMPLE = Path(__file__).parent / "fixtures" / "opensky_sample.json"


@pytest.fixture
def opensky_response() -> dict:
    """A real OpenSky answer: 27 aircraft around northern Morocco, 22 December 2026."""
    return json.loads(SAMPLE.read_text())


@pytest.fixture
def snapshot(opensky_response) -> Snapshot:
    time = opensky_response["time"]
    return Snapshot(time, [parse_state(state, time) for state in opensky_response["states"]])


class FakeProducer:
    """Remembers what was sent, instead of sending it."""

    def __init__(self, partitions: int = 3):
        self.sent = []
        self.partitions = partitions

    def send(self, topic, value, key=None, partition=-1, headers=None):
        self.sent.append({"topic": topic, "value": value, "key": key, "partition": partition, "headers": headers})

    def flush(self):
        pass

    def partition_count(self, topic):
        return self.partitions

    def values(self, topic):
        return [m["value"] for m in self.sent if m["topic"] == topic]


class Message:
    """Looks like a Kafka message."""

    def __init__(self, value: bytes, topic: str = "", partition: int = 0):
        self._value, self._topic, self._partition = value, topic, partition

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def error(self):
        return None


@pytest.fixture
def producer() -> FakeProducer:
    return FakeProducer()
