"""The whole pipeline, with real programs and a test broker. Some programs are killed on purpose.

Not covered here: Neo4j and the live OpenSky API. See scripts/smoke_test.py.
"""

import os
import subprocess
import sys
import time

import pytest
from kafka_test_broker import KafkaTestBroker
from synthetic import daily_cycle

from scripts import create_topics, smoke_test
from src.common import kafka_io
from src.common.areas import FL_REGIONS
from src.common.topics import ALERTS, ANALYTICS, DEAD_LETTER, GLOBAL_MODEL, PREDICTIONS, RAW, TOPICS
from src.config.settings import settings
from src.fl.windows import WindowStore
from src.producers.flight_producer import Snapshot, publish

POSITIONS = {"europe": (48.9, 2.4), "america": (40.6, -90.0), "africa_middle_east": (25.2, 45.3)}
START = 1_797_984_000  # 23 December 2026, 00:00 UTC
PROGRAMS = {
    "filter": ["src.consumers.filter_consumer"],
    "alerts": ["src.consumers.alert_consumer"],
    "analytics": ["src.consumers.analytics_consumer"],
    "server": ["src.fl.server.model_aggregator"],
    **{region: ["src.fl.client.local_trainer", region] for region in FL_REGIONS},
}


def make_snapshots(count: int) -> list[tuple[Snapshot, dict]]:
    """One snapshot per 10-minute window, and the true number of aircraft in each region."""
    cycles = {region: list(daily_cycle(region, days=2).values()) for region in FL_REGIONS}
    result = []
    for i in range(count):
        moment = START + i * 600
        truth = {region: round(cycles[region][i].traffic / 100) for region in FL_REGIONS}
        flights = [
            {
                "type": "flight",
                "flight_id": f"{region}{n}-{moment}",
                "snapshot_time": moment,
                "position_time": moment,
                "icao24": f"{region}{n}",
                "callsign": f"TEST{n}",
                "origin_country": "Test",
                "latitude": POSITIONS[region][0],
                "longitude": POSITIONS[region][1],
                "altitude": 10_000,
                "on_ground": False,
                "velocity": 800,
                "heading": 0,
                "vertical_rate": 0,
                "squawk": "7700" if (i, n, region) == (5, 0, "europe") else "1000",
            }
            for region, total in truth.items()
            for n in range(total)
        ]
        result.append((Snapshot(moment, flights), truth))
    return result


class Pipeline:
    def __init__(self, address: str, folder):
        self.environment = os.environ | {
            "KAFKA_BOOTSTRAP_SERVERS": address,
            "DATA_DIR": str(folder),
            "ROUND_SECONDS": "0.2",
            "ROUND_TIMEOUT_SECONDS": "3",
            "MIN_TRAIN_SAMPLES": "10",
        }
        self.running: dict[str, subprocess.Popen] = {}

    def start(self, name: str) -> None:
        self.running[name] = subprocess.Popen([sys.executable, "-m", *PROGRAMS[name]], env=self.environment)

    def crash(self, name: str) -> None:
        """Like a power cut: the program has no time to save or to say goodbye."""
        self.running.pop(name).kill()

    def stop_all(self) -> dict[str, int]:
        for process in self.running.values():
            process.terminate()  # the same signal as `docker stop`
        return {name: process.wait(20) for name, process in self.running.items()}


def wait_for(condition, seconds: float = 60):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        value = condition()
        if value:
            return value
        time.sleep(0.5)
    pytest.fail("Too slow, or something is stuck")


@pytest.fixture
def server():
    """The test broker, or a real and EMPTY Kafka in GitHub Actions (TEST_KAFKA_SERVER)."""
    address = os.environ.get("TEST_KAFKA_SERVER")
    broker = None if address else KafkaTestBroker({name: count for name, (count, _) in TOPICS.items()})
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(settings, "kafka_bootstrap_servers", address or broker.address)
        if address:
            create_topics.main()
            assert kafka_io.read_last(ANALYTICS, 1) == [], "This Kafka has real data: test flights would damage it"
        yield settings.kafka_bootstrap_servers
    if broker:
        broker.close()


@pytest.mark.skipif(sys.platform == "win32", reason="uses Linux signals, it runs in Docker and in the CI")
def test_nothing_is_lost_or_counted_twice(tmp_path, server):
    pipeline = Pipeline(server, tmp_path)
    producer = kafka_io.SafeProducer()
    snapshots = make_snapshots(200)

    try:
        for name in PROGRAMS:
            if name != "america":
                pipeline.start(name)

        producer.send(RAW, b"this is not JSON")
        for first in (0, 90):
            for snapshot, _ in snapshots[first : first + 45]:
                publish(snapshot, producer)
            # Worst moment for the client: its last window is still open, only in memory.
            wait_for(lambda done=first + 44: len(WindowStore(tmp_path, "europe").windows) >= done)
            time.sleep(1)
            pipeline.crash("europe")
            # Worst moment for the filter: it has work waiting.
            for snapshot, _ in snapshots[first + 45 : first + 90]:
                publish(snapshot, producer)
            pipeline.crash("filter")
            pipeline.start("filter")
            pipeline.start("europe")
        pipeline.start("america")  # this client arrives late

        # The three clients end up in the same round, and the model improves round after round.
        wait_for(lambda: any(len(m["clients"]) == 3 for m in kafka_io.read_last(GLOBAL_MODEL, 1)))

        # Worst moment for the statistics: only half of the snapshot has arrived.
        cut = snapshots[180][0]
        for flight in cut.flights:
            producer.send(RAW, flight, key=flight["icao24"])
        producer.flush()
        time.sleep(3)
        pipeline.crash("analytics")
        pipeline.start("analytics")
        publish(Snapshot(cut.time, []), producer)  # the end markers

        for snapshot, _ in snapshots[181:]:
            publish(snapshot, producer)
        # Count the different times: after a crash, some statistics come twice.
        wait_for(lambda: len({s["time"] for s in kafka_io.read_last(ANALYTICS, 500)}) >= 200)

        # Every window, in every region, has exactly the true number of aircraft.
        # The last window is still open, so it is not in the files yet.
        for region in FL_REGIONS:
            expected = {s.time: truth[region] for s, truth in snapshots[:-1]}
            wait_for(lambda region=region: len(WindowStore(tmp_path, region).windows) >= 199)
            assert {t: w.traffic for t, w in WindowStore(tmp_path, region).windows.items()} == expected
            assert len(WindowStore(tmp_path, region).path.read_text().splitlines()) == 199

        # After a crash some statistics are published again. That is fine if they are identical:
        # Neo4j stores them by time, so the second one replaces the first one.
        truths = {snapshot.time: truth for snapshot, truth in snapshots}
        summaries = kafka_io.read_last(ANALYTICS, 500)
        assert {s["time"] for s in summaries} == set(truths)
        for summary in summaries:
            assert {region: summary[region] for region in FL_REGIONS} == truths[summary["time"]]

        assert [a["type"] for a in kafka_io.read_last(ALERTS, 10)] == ["EMERGENCY_CODE"]
        predictions = wait_for(lambda: kafka_io.read_last(PREDICTIONS, 100))
        assert {p["region"] for p in predictions} == set(FL_REGIONS)

        reader = kafka_io.make_consumer("test", [DEAD_LETTER])
        (broken,) = wait_for(lambda: kafka_io.poll_batch(reader))
        reader.close()
        assert broken.value() == b"this is not JSON"
        assert dict(broken.headers())["error"] == b"not a JSON object"

        assert "11 topics" in smoke_test.check_topics()
        assert "all there" in smoke_test.check_nothing_lost()
        assert "clients" in smoke_test.check_learning()

        assert set(pipeline.stop_all().values()) == {0}  # everybody stops cleanly
    finally:
        for process in pipeline.running.values():
            process.kill()
