"""The import of past days, with a very small invented archive instead of 3.5 GB."""

import gzip
import io
import json
import tarfile
from datetime import date

import numpy as np
import pytest

from scripts import export_flights, import_history
from src.fl.evaluation.dataset import add_rows, read_dataset

DAY = date(2026, 12, 1)
DAY_START = 1_796_083_200
PARIS, CASABLANCA = (48.9, 2.4), (33.4, -7.6)


def trace(name: str, positions: list) -> tuple[str, bytes]:
    """`positions`: (seconds since midnight, (latitude, longitude), altitude in feet or "ground")."""
    rows = [
        [t - 0.5, lat, lon, altitude, 450.1, None, 0, 0, None, "adsb_icao"] for t, (lat, lon), altitude in positions
    ]
    content = {"icao": name, "timestamp": DAY_START + 0.5, "trace": rows}
    return f"./traces/00/trace_full_{name}.json", gzip.compress(json.dumps(content, separators=(",", ":")).encode())


def archive(*files: tuple[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as tar:
        for name, content in files:
            info = tarfile.TarInfo(name)
            info.size = len(content)
            tar.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


@pytest.fixture
def counts(monkeypatch):
    content = archive(
        # Over Paris at 00:00:50, then silence: only the picture of 00:01:00 can use this position.
        trace("a1", [(50, PARIS, 30_000)]),
        # On the ground at 00:03:00, then it takes off and flies to Casablanca.
        trace("a2", [(180, PARIS, "ground"), (300, PARIS, 2_000), (420, CASABLANCA, None)]),
        trace("~a3", [(60, PARIS, 30_000)]),
        ("./README.txt", b"hello"),
    )
    monkeypatch.setattr(import_history, "Download", lambda day: io.BytesIO(content))
    return import_history.read_day(DAY)


def test_each_aircraft_is_counted_where_it_was_at_that_moment(counts):
    assert counts["france"][0] == pytest.approx(2 / 5)  # a1 at 00:01 and a2 at 00:05, over 5 pictures
    assert counts["morocco"][0] == pytest.approx(1 / 5)  # unknown altitude is still a flight
    assert counts["world"][0] == pytest.approx(3 / 5)
    assert counts["gulf"][0] == 0


def test_a_day_has_144_windows_and_old_positions_are_forgotten(counts):
    assert {len(values) for values in counts.values()} == {144}
    assert all(values[1:].sum() == 0 for values in counts.values())


def test_a_day_where_the_antennas_failed_is_refused():
    normal = np.full(144, 8000.0)
    assert import_history.is_complete(normal)
    assert not import_history.is_complete(np.where(np.arange(144) < 140, normal, 400))


def test_the_download_is_tried_again(monkeypatch, counts):
    answers = iter([ConnectionError("cut"), counts])

    def count_day(day):
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(import_history, "count_day", count_day)
    monkeypatch.setattr(import_history.time, "sleep", lambda seconds: None)
    assert import_history.read_day(DAY) is counts


def test_the_dataset_file_can_be_read_again(tmp_path, counts):
    path = tmp_path / "data.csv"
    add_rows(DAY_START, counts, path)
    add_rows(DAY_START + 86_400, counts, path)
    france = read_dataset(path)["france"]
    assert len(france) == 288
    assert france[DAY_START].traffic == france[DAY_START + 86_400].traffic == 0.4


class FakeResponse:
    def __init__(self, content: bytes | None, announced: int | None = None):
        self.status_code = 404 if content is None else 200
        self.raw = io.BytesIO(content or b"")
        self.headers = {"Content-Length": str(announced or len(content or b""))}

    def raise_for_status(self):
        assert self.status_code == 200, "not found"


def test_the_parts_are_read_like_one_file(monkeypatch):
    answers = iter([FakeResponse(b"hello "), FakeResponse(b"world"), FakeResponse(None)])
    monkeypatch.setattr(import_history.requests, "get", lambda *_, **__: next(answers))
    assert import_history.Download(DAY).readall() == b"hello world"


def test_a_cut_download_is_an_error_not_a_day_with_less_traffic(monkeypatch):
    monkeypatch.setattr(import_history.requests, "get", lambda *_, **__: FakeResponse(b"hel", announced=6))
    with pytest.raises(ConnectionError):
        import_history.Download(DAY).readall()


def test_recorded_flights_are_cut_at_the_gaps_and_cross_the_pacific():
    path = {0: (0, 3590), 1: (2, -3595), 3: (4, 0), 4: (5, 1), 5: (900, 1), 6: (901, 1)}
    flights = export_flights.cut_flights(path)
    assert [first for first, _ in flights] == [0, 3, 5]  # gap at frame 2, impossible jump at frame 5
    assert export_flights.encode(*flights[0]) == b"\x00\x02\x00\x00\x06\x0e\x02\x0f"  # 15 steps east, not 7185 west
