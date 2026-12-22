import json

import pytest

from src.common.areas import FL_REGIONS, region_of
from src.common.topics import DEAD_LETTER, FILTERED, region_topic
from src.consumers.filter_consumer import FlightFilter, find_error


def test_real_sample(snapshot, producer):
    flight_filter = FlightFilter(producer)
    for flight in snapshot.flights:
        flight_filter.route(json.dumps(flight).encode(), flight, 0)
    valid = {f["callsign"] for f in producer.values(FILTERED)}
    assert len(valid) == 26
    assert "RYR1255" not in valid  # its position is 122 seconds old
    assert producer.values(DEAD_LETTER) == []  # old is not the same as broken


@pytest.mark.parametrize(
    "change, error",
    [
        ({"latitude": 95}, "bad latitude"),
        ({"longitude": "west"}, "bad longitude"),
        ({"altitude": "high"}, "bad altitude"),
        ({"velocity": -5}, "negative velocity"),
        ({"velocity": float("nan")}, "bad velocity"),
        ({"icao24": None}, "no aircraft id"),
        ({"snapshot_time": None}, "no snapshot time"),
    ],
)
def test_broken_messages_go_to_the_dead_letter_topic(snapshot, producer, change, error):
    flight = snapshot.flights[0] | change
    assert find_error(flight) == error
    FlightFilter(producer).route(b"original bytes", flight, 0)
    assert producer.sent == [
        {"topic": DEAD_LETTER, "value": b"original bytes", "key": None, "partition": -1, "headers": {"error": error}}
    ]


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
    marker = {"type": "snapshot_end", "snapshot_time": 1, "partition": 2, "partitions": 3}
    FlightFilter(producer).route(b"", marker, 2)
    assert {m["topic"] for m in producer.sent} == {FILTERED, *map(region_topic, FL_REGIONS)}
    assert next(m for m in producer.sent if m["topic"] == FILTERED)["partition"] == 2
