"""The import of past days, with a very small invented archive instead of 3.5 GB."""

import gzip
import io
import json
import tarfile
from datetime import date

import pytest

from scripts import import_history
from src.common.areas import FL_REGIONS
from src.fl.windows import Window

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
def windows(monkeypatch):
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


def test_each_aircraft_is_counted_where_it_was_at_that_moment(windows):
    first = {region: windows[region][0] for region in FL_REGIONS}
    assert first["europe"].start == DAY_START
    assert first["europe"].traffic == pytest.approx(2 / 5)  # a1 at 00:01 and a2 at 00:05, over 5 pictures
    assert first["europe"].on_ground_share == pytest.approx(1 / 5)  # a2 alone and on the ground at 00:03
    assert first["africa_middle_east"].traffic == pytest.approx(1 / 5)  # unknown altitude is still a flight
    assert first["america"].traffic == 0


def test_a_day_has_144_windows_and_old_positions_are_forgotten(windows):
    assert [len(windows[region]) for region in FL_REGIONS] == [144] * 3
    assert all(window.traffic == 0 for region in FL_REGIONS for window in windows[region][1:])


def test_a_day_where_the_antennas_failed_is_refused():
    normal = {region: [Window(i, 100, 0.1, 5) for i in range(144)] for region in FL_REGIONS}
    assert import_history.is_complete(normal)
    one_region_closes = normal | {"europe": [Window(i, 100 if i < 140 else 0, 0.1, 5) for i in range(144)]}
    assert import_history.is_complete(one_region_closes)  # possible: the airspace of one region can close
    failure = {region: [Window(i, 100 if i < 140 else 5, 0.1, 5) for i in range(144)] for region in FL_REGIONS}
    assert not import_history.is_complete(failure)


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
