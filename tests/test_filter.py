import json

import pytest
from conftest import FakeProducer, Message

from src.common.areas import FL_REGIONS, region_of
from src.common.kafka_io import to_json
from src.common.messages import find_error
from src.common.topics import DEAD_LETTER, FILTERED, region_topic
from src.consumers.alert_consumer import AlertDetector
from src.consumers.analytics_consumer import Analytics
from src.consumers.filter_consumer import FlightFilter
from src.consumers.neo4j_consumer import Storage
from src.fl.client.local_trainer import FederatedClient
from src.fl.windows import WindowStore


def test_real_sample(snapshot, producer):
    flight_filter = FlightFilter(producer)
    for flight in snapshot.flights:
        flight_filter.route(json.dumps(flight).encode(), flight, 0)
    valid = {f["callsign"] for f in producer.values(FILTERED)}
    assert len(valid) == 26
    assert "RYR1255" not in valid  # its position is 122 seconds old
    assert producer.values(DEAD_LETTER) == []  # old is not the same as broken


@pytest.mark.parametrize(
    "change, field",
    [
        ({"latitude": 95}, "latitude"),
        ({"longitude": "west"}, "longitude"),
        ({"altitude": "high"}, "altitude"),
        ({"velocity": -5}, "velocity"),
        ({"velocity": float("nan")}, "velocity"),
        ({"altitude": float("inf")}, "altitude"),
        ({"icao24": None}, "icao24"),
        ({"snapshot_time": None}, "snapshot_time"),
        ({"type": "balloon"}, "type"),
    ],
)
def test_broken_messages_go_to_the_dead_letter_topic(snapshot, producer, change, field):
    flight = snapshot.flights[0] | change
    error = find_error(flight)
    assert error.startswith(field + ":")
    FlightFilter(producer).route(b"original bytes", flight, 0)
    assert producer.sent == [
        {"topic": DEAD_LETTER, "value": b"original bytes", "key": None, "partition": -1, "headers": {"error": error}}
    ]


WRONG_VALUES = [None, "text", -1, 3.5, True, [], {}, float("inf")]
MARKER = {"type": "snapshot_end", "snapshot_time": 1_797_957_754, "partition": 0, "partitions": 1}


@pytest.mark.parametrize("kind", ["flight", "snapshot_end"])
def test_no_message_can_stop_the_platform(snapshot, tmp_path, kind):
    """Remove each field, then replace it by many wrong values. Before, this crashed the filter for ever."""
    good = snapshot.flights[0] if kind == "flight" else MARKER
    tries = [{k: v for k, v in good.items() if k != field} for field in good]
    tries += [good | {field: value} for field in good for value in WRONG_VALUES]
    dead = 0
    for message in tries:
        output = FakeProducer()
        FlightFilter(output).handle([Message(json.dumps(message).encode())])
        dead += len(output.values(DEAD_LETTER))
        accepted = [Message(to_json(m), FILTERED) for m in output.values(FILTERED)]
        Analytics(output).handle(accepted)
        AlertDetector(output).handle(accepted)
        Storage(NoDatabase()).handle(accepted)
        client = FederatedClient("europe", WindowStore(tmp_path, "europe"))
        for m in output.values(region_topic("africa_middle_east")):
            client.add_message(m)
    assert dead > len(tries) / 2


class NoDatabase:
    def save_flights(self, flights):
        pass

    save_snapshots = save_flights


def test_text_that_is_not_json_does_not_stop_the_consumer(producer):
    FlightFilter(producer).route(b"{broken", None, 0)
    assert producer.values(DEAD_LETTER) == [b"{broken"]


def test_one_aircraft_belongs_to_one_region_only():
    for latitude in range(-90, 91):
        for longitude in range(-180, 181):
            owners = [name for name, box in FL_REGIONS.items() if box.contains(latitude, longitude)]
            assert len(owners) <= 1, (latitude, longitude, owners)


def test_region_uses_the_position():
    assert region_of(48.9, 2.4) == "europe"  # Paris
    assert region_of(33.4, -7.6) == "africa_middle_east"  # Casablanca
    assert region_of(40.6, -73.8) == "america"  # New York
    assert region_of(35.6, 139.8) is None  # Tokyo


def test_a_client_receives_only_what_it_needs(snapshot, producer):
    flight = snapshot.flights[0]
    FlightFilter(producer).route(b"", flight, 0)
    (received,) = producer.values(region_topic("africa_middle_east"))
    assert set(received) == {"type", "snapshot_time", "icao24", "on_ground"}


def test_the_end_marker_reaches_every_topic(producer):
    marker = MARKER | {"partition": 2, "partitions": 3}
    FlightFilter(producer).route(b"", marker, 2)
    assert {m["topic"] for m in producer.sent} == {FILTERED, *map(region_topic, FL_REGIONS)}
    assert next(m for m in producer.sent if m["topic"] == FILTERED)["partition"] == 2
