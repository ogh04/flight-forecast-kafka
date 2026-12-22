"""The tests of the most important bug: traffic must be the traffic, not the way we measure it."""

import random

import pytest

from src.common.snapshots import SnapshotAssembler
from src.fl.windows import Window, WindowBuilder, WindowStore


def sky(aircraft: int, on_ground: int = 0) -> list[dict]:
    return [{"icao24": str(i), "on_ground": i < on_ground} for i in range(aircraft)]


def build(times, flights) -> list[Window]:
    builder = WindowBuilder(600)
    windows = [builder.add(t, flights(t) if callable(flights) else flights) for t in times]
    return [w for w in windows if w]


@pytest.mark.parametrize("every", [30, 91, 300])
def test_a_constant_sky_gives_constant_traffic_at_any_speed(every):
    windows = build(range(0, 6001, every), sky(1000, on_ground=100))
    assert len(windows) >= 9
    assert {w.traffic for w in windows} == {900}


def test_the_old_method_saw_changes_in_a_constant_sky():
    """Random samples of 20 to 50 aircraft, like the original producer. 8% are in our region."""
    rng = random.Random(1)
    busy = []
    for _ in range(400):
        events = sum(a < 800 for _ in range(4) for a in rng.sample(range(10_000), rng.randint(20, 50)))
        busy.append(events >= 12)  # the old fixed limit of Africa / Middle East
    changes = sum(a != b for a, b in zip(busy, busy[1:], strict=False))
    assert changes > 100  # HIGH, LOW, HIGH, LOW... and the sky never changed


def test_a_missing_snapshot_is_not_a_drop_in_traffic():
    windows = build([0, 91, 182, 600, 1200], sky(500))
    assert [(w.snapshots, w.traffic) for w in windows] == [(3, 500), (1, 500)]


def test_no_data_gives_no_window():
    windows = build([0, 300, 6000, 6600], sky(500))
    assert [w.start for w in windows] == [0, 6000]  # nothing is invented between them


def message(time, aircraft):
    return {"type": "flight", "snapshot_time": time, "icao24": aircraft, "on_ground": False}


def marker(time, partition):
    return {"type": "snapshot_end", "snapshot_time": time, "partition": partition, "partitions": 2}


def test_a_snapshot_is_complete_only_with_all_its_markers():
    assembler = SnapshotAssembler()
    assert assembler.add(message(1, "a")) is None
    assert assembler.add(marker(1, 0)) is None
    assert assembler.add(message(1, "b")) is None  # the slow partition
    time, flights = assembler.add(marker(1, 1))
    assert (time, len(flights)) == (1, 2)


def test_duplicates_change_nothing():
    assembler = SnapshotAssembler()
    for m in (message(1, "a"), message(1, "a"), marker(1, 0), marker(1, 0)):
        assert assembler.add(m) is None
    assert len(assembler.add(marker(1, 1))[1]) == 1
    assert assembler.add(message(1, "a")) is None  # read again after the end


def test_an_incomplete_snapshot_is_ignored():
    assembler = SnapshotAssembler()
    assembler.add(message(1, "a"))  # its markers never arrive
    assembler.add(message(2, "a"))
    assembler.add(marker(2, 0))
    assert assembler.add(marker(2, 1))[0] == 2


def test_the_store_survives_a_restart_and_refuses_duplicates(tmp_path):
    window = Window(600, 42.0, 6)
    assert WindowStore(tmp_path, "europe").save(window)
    after_restart = WindowStore(tmp_path, "europe")
    assert after_restart.windows == {600: window}
    assert not after_restart.save(window)


def test_half_a_line_after_a_power_cut_does_not_stop_the_client(tmp_path):
    store = WindowStore(tmp_path, "europe")
    store.save(Window(600, 42.0, 6))
    with store.path.open("a") as file:
        file.write('{"start": 1200, "traf')
    again = WindowStore(tmp_path, "europe")
    assert list(again.windows) == [600]
    assert again.save(Window(1200, 43.0, 6))  # the lost window comes again from Kafka
    assert WindowStore(tmp_path, "europe").windows == again.windows
    assert len(store.path.read_text().splitlines()) == 2


def test_a_window_is_really_on_the_disk_before_the_client_continues(tmp_path, monkeypatch):
    """Without this, a power cut could lose the window after its position was saved in Kafka."""
    store = WindowStore(tmp_path, "europe")
    on_disk = []
    monkeypatch.setattr("os.fsync", lambda number: on_disk.append(store.path.read_text()))
    store.save(Window(600, 42.0, 6))
    assert len(on_disk) == 1 and "42.0" in on_disk[0]
