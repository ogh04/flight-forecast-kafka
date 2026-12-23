from conftest import Message

from src.common.kafka_io import to_json
from src.common.topics import ALERTS, ANALYTICS
from src.consumers.alert_consumer import AlertDetector, detect
from src.consumers.analytics_consumer import Analytics, summarise


def by_callsign(snapshot, callsign):
    return next(f for f in snapshot.flights if f["callsign"] == callsign)


def test_a_normal_helicopter_is_not_an_alert(snapshot):
    """HTY108, 259 m and 284 km/h near Ceuta. The old rule (below 500 m) raised a HIGH alert."""
    assert detect(by_callsign(snapshot, "HTY108")) == []


def test_the_real_sample_has_no_alert(snapshot):
    assert [detect(f) for f in snapshot.flights if detect(f)] == []


def test_a_missing_altitude_is_not_zero_metres(snapshot):
    assert detect(snapshot.flights[0] | {"altitude": None, "velocity": 900}) == []


def test_emergency_code(snapshot):
    ((kind, severity, _),) = detect(snapshot.flights[0] | {"squawk": "7700"})
    assert (kind, severity) == ("EMERGENCY_CODE", "HIGH")


def test_exactly_zero_metres_at_full_speed_is_a_sensor_without_data(snapshot):
    """Seen in the first real run: two aircraft "at 0 m" and 667 km/h."""
    assert detect(snapshot.flights[0] | {"altitude": 0.0, "velocity": 667, "on_ground": False}) == []


def test_fast_descent_and_low_and_fast(snapshot):
    flight = snapshot.flights[0]
    assert detect(flight | {"vertical_rate": -40})[0][0] == "FAST_DESCENT"
    assert detect(flight | {"altitude": 200, "velocity": 700})[0][0] == "LOW_AND_FAST"
    assert detect(flight | {"altitude": 200, "velocity": 700, "on_ground": True}) == []


def test_the_same_alert_is_not_repeated_every_snapshot(snapshot, producer):
    detector = AlertDetector(producer)
    flight = snapshot.flights[0] | {"squawk": "7700"}
    for minute in (0, 2, 4, 40):
        detector.check(flight | {"snapshot_time": flight["snapshot_time"] + minute * 60})
    assert len(producer.values(ALERTS)) == 2  # at 0 and at 40 minutes


def test_analytics_ignores_missing_values(snapshot):
    flights = [
        snapshot.flights[0] | {"altitude": 10_000, "velocity": 800},
        snapshot.flights[1] | {"altitude": None, "velocity": None},
        snapshot.flights[2] | {"on_ground": True, "altitude": 0, "velocity": 20},
    ]
    summary = summarise(100, flights)
    assert summary["average_altitude_m"] == 10_000  # the old version gave 3,333
    assert (summary["airborne"], summary["on_ground"]) == (2, 1)


def test_nothing_is_committed_in_the_middle_of_a_snapshot(snapshot, producer):
    """After a crash here, the statistics would count only half of the aircraft."""
    analytics = Analytics(producer)
    time = snapshot.time
    flights = [Message(to_json(f)) for f in snapshot.flights]
    markers = [
        Message(to_json({"type": "snapshot_end", "snapshot_time": time, "partition": p, "partitions": 2}))
        for p in range(2)
    ]
    assert analytics.handle(flights) is False
    assert analytics.handle(markers[:1]) is False
    assert analytics.handle(markers[1:]) is True
    (summary,) = producer.values(ANALYTICS)
    assert summary["airborne"] + summary["on_ground"] == 27
