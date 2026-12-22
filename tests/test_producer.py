import threading

import pytest
import requests

from src.common.topics import RAW
from src.producers.flight_producer import OpenSkyClient, RateLimited, Snapshot, parse_state, poll_interval, publish, run


def test_reads_a_real_opensky_answer(snapshot):
    assert len(snapshot.flights) == 27
    flight = next(f for f in snapshot.flights if f["callsign"] == "RAM1632")
    assert flight["icao24"] == "020112"
    assert flight["origin_country"] == "Morocco"
    assert flight["velocity"] == pytest.approx(166.39 * 3.6, abs=0.1)  # m/s -> km/h


def test_keeps_the_time_of_the_aircraft_not_the_time_of_the_computer(snapshot):
    flight = next(f for f in snapshot.flights if f["callsign"] == "RYR1255")
    assert flight["snapshot_time"] - flight["position_time"] == 122  # a real position, 2 minutes old


def test_a_missing_value_stays_missing():
    state = ["abc123", None, "Spain", None, 100, None, None, None, False, None, None, None, None, None, None, False, 0]
    flight = parse_state(state, 100)
    assert flight["altitude"] is None and flight["velocity"] is None and flight["callsign"] is None


def test_the_same_message_always_has_the_same_id(opensky_response):
    state, time = opensky_response["states"][0], opensky_response["time"]
    assert parse_state(state, time)["flight_id"] == parse_state(state, time)["flight_id"]


def test_sends_every_aircraft_with_its_id_as_key(snapshot, producer):
    publish(snapshot, producer)
    flights = [m for m in producer.sent if m["value"]["type"] == "flight"]
    assert len(flights) == 27
    assert all(m["key"] == m["value"]["icao24"] for m in flights)


def test_sends_one_end_marker_per_partition_after_the_flights(snapshot, producer):
    publish(snapshot, producer)
    markers = producer.sent[-3:]
    assert [m["partition"] for m in markers] == [0, 1, 2]
    assert all(m["value"]["type"] == "snapshot_end" for m in markers)


@pytest.mark.parametrize("has_account, credits", [(True, 4000), (False, 400)])
def test_the_daily_credits_last_the_whole_day(has_account, credits):
    assert 86_400 / poll_interval(has_account) * 4 <= credits


@pytest.mark.parametrize("error", [requests.ConnectionError("down"), RateLimited(900)])
def test_publishes_nothing_when_opensky_fails(producer, error):
    """The old version sent invented flights here."""
    stop = threading.Event()

    class BrokenClient(OpenSkyClient):
        def fetch(self):
            stop.set()
            raise error

    run(BrokenClient(), producer, stop)
    assert producer.values(RAW) == []


class FakeClient(OpenSkyClient):
    """Gives these pictures one after the other, then stops the program."""

    def __init__(self, pictures, stop):
        super().__init__()
        self.pictures, self.stop = list(pictures), stop

    def fetch(self):
        picture = self.pictures.pop(0)
        if not self.pictures:
            self.stop.set()
        return picture


def test_a_picture_with_half_of_the_sky_is_refused(snapshot, producer, monkeypatch):
    def picture(seconds, aircraft):
        return Snapshot(1000 + seconds, snapshot.flights[:aircraft])

    stop = threading.Event()
    monkeypatch.setattr(stop, "wait", lambda seconds: None)
    pictures = [picture(0, 27), picture(90, 10), picture(180, 26), picture(270, 5), picture(4000, 5)]
    run(FakeClient(pictures, stop), producer, stop)
    markers = {m["value"]["snapshot_time"] for m in producer.sent if m["value"]["type"] == "snapshot_end"}
    assert markers == {1000, 1180, 5000}  # after one hour the new level is accepted
