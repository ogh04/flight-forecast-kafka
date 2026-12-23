import time

import pytest

from scripts import smoke_test


def test_the_smoke_test_sees_a_lost_flight(snapshot):
    raw = [*snapshot.flights, {"type": "snapshot_end"}, {"broken": True}]
    count, lost = smoke_test.lost_flights(raw, snapshot.flights, snapshot.time)
    assert count > 0 and not lost
    good = next(f for f in snapshot.flights if smoke_test.is_usable(f))
    kept = [f for f in snapshot.flights if f != good]
    assert smoke_test.lost_flights(raw, kept, snapshot.time) == (count, {good["flight_id"]})


@pytest.mark.parametrize("minutes, words", [(-59, "in the future"), (60, "60 minutes old")])
def test_the_smoke_test_sees_a_wrong_clock_and_an_old_picture(monkeypatch, minutes, words):
    """In the first real run the clock of the computer was one hour late, and the test said OK."""
    summary = {"time": time.time() - minutes * 60, "airborne": 8627}
    monkeypatch.setattr(smoke_test, "read_last", lambda topic, count: [summary])
    with pytest.raises(AssertionError, match=words):
        smoke_test.check_statistics()
