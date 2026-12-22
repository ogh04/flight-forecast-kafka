"""Build traffic windows from past days, so that we do not have to wait for days of live data.

python -m scripts.import_history 2026-12-01 2026-12-21

Source: the daily history of adsb.lol (Open Database License, https://www.adsb.lol/docs/open-data/historical/).
One day is about 3.5 GB. It is read during the download and never stored: we keep only the counts.

The result goes to datasets/adsb_lol and is never mixed with the live data, because adsb.lol and OpenSky
do not have the same antennas, so they do not see exactly the same number of aircraft.
"""

import gzip
import io
import logging
import re
import sys
import tarfile
from datetime import UTC, date, datetime, timedelta
from multiprocessing import Pool
from pathlib import Path

import numpy as np
import requests

from src.common.areas import FL_REGIONS, region_of
from src.common.kafka_io import setup_logging
from src.config.settings import settings
from src.consumers.filter_consumer import MAX_POSITION_AGE
from src.fl.windows import Window, WindowStore

log = logging.getLogger("history")

FOLDER = Path("datasets/adsb_lol")
URL = "https://github.com/adsblol/globe_history_{day:%Y}/releases/download/{tag}/{tag}.tar.{part}"
TAG = "v{day:%Y.%m.%d}-planes-readsb-prod-0"
DAY = 86_400
SNAPSHOT_EVERY = 120  # seconds, close to the live producer
# The first picture is at 00:01, because the positions of the day before are in another file.
SNAPSHOTS = np.arange(60, DAY, SNAPSHOT_EVERY)

# The first four values of a position: seconds since the start, latitude, longitude, altitude.
POSITION = re.compile(rb'\[([\d.]+),(-?[\d.]+),(-?[\d.]+),(-?\d+|"ground"|null)')
START = re.compile(rb'"timestamp":\s*([\d.]+)')


class Download(io.RawIOBase):
    """The parts of one day (.aa, .ab, ...) read one after the other, like a single file."""

    def __init__(self, day: date):
        self._urls = (URL.format(day=day, tag=TAG.format(day=day), part=f"a{letter}") for letter in "abcdefgh")
        self._next_part(first=True)

    def _next_part(self, first: bool = False) -> bool:
        self._response = requests.get(next(self._urls), stream=True, timeout=60)
        if self._response.status_code == 404 and not first:
            return False  # there are no more parts
        self._response.raise_for_status()
        self._left = int(self._response.headers["Content-Length"])
        return True

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        while self._left == 0:
            if not self._next_part():
                return 0
        data = self._response.raw.read(min(len(buffer), self._left))
        if not data:
            raise ConnectionError("the download stopped before the end")
        self._left -= len(data)
        buffer[: len(data)] = data
        return len(data)


def add_aircraft(content: bytes, day_start: int, airborne: dict, on_ground: dict) -> None:
    """Add one aircraft to the count of each snapshot where it was seen in the last 60 seconds."""
    positions = POSITION.findall(content)
    if not positions:
        return
    offset = float(START.search(content).group(1)) - day_start
    times = np.array([float(p[0]) for p in positions]) + offset
    last = np.searchsorted(times, SNAPSHOTS, side="right") - 1
    seen = np.flatnonzero((last >= 0) & (SNAPSHOTS - times[last] <= MAX_POSITION_AGE))
    for snapshot in seen:
        _, latitude, longitude, altitude = positions[last[snapshot]]
        region = region_of(float(latitude), float(longitude))
        if region:
            counts = on_ground if altitude == b'"ground"' else airborne
            counts[region][snapshot] += 1


def make_windows(day_start: int, airborne: np.ndarray, on_ground: np.ndarray) -> list[Window]:
    """The same definition as the live WindowBuilder: averages of the snapshots of each window."""
    per_window = settings.window_seconds // SNAPSHOT_EVERY
    total = airborne + on_ground
    share = np.divide(on_ground, total, out=np.zeros(len(total)), where=total > 0)
    traffic = airborne.reshape(-1, per_window).mean(axis=1)
    shares = share.reshape(-1, per_window).mean(axis=1)
    return [
        Window(day_start + i * settings.window_seconds, round(float(t), 1), round(float(s), 4), per_window)
        for i, (t, s) in enumerate(zip(traffic, shares, strict=True))
    ]


def read_day(day: date) -> dict[str, list[Window]]:
    day_start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
    airborne = {region: np.zeros(len(SNAPSHOTS)) for region in FL_REGIONS}
    on_ground = {region: np.zeros(len(SNAPSHOTS)) for region in FL_REGIONS}
    aircraft = 0
    with tarfile.open(fileobj=io.BufferedReader(Download(day), 1 << 20), mode="r|") as archive:
        for file in archive:
            # A name with "~" is not a real aircraft id, and OpenSky does not have these.
            if "trace_full_" in file.name and "~" not in file.name:
                content = archive.extractfile(file).read()
                add_aircraft(gzip.decompress(content), day_start, airborne, on_ground)
                aircraft += 1
    log.info("%s: %d aircraft", day, aircraft)
    return {region: make_windows(day_start, airborne[region], on_ground[region]) for region in FL_REGIONS}


def is_complete(windows: dict[str, list[Window]]) -> bool:
    """False if the world loses half of its aircraft in 10 minutes: the antennas failed, not the airlines."""
    world = np.sum([[window.traffic for window in region] for region in windows.values()], axis=0)
    return bool(np.all(world[1:] >= world[:-1] / 2))


def main(first: date, last: date) -> None:
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    stores = {region: WindowStore(FOLDER, region) for region in FL_REGIONS}
    known = {datetime.fromtimestamp(start, UTC).date() for start in stores["europe"].windows}
    with Pool(2) as pool:
        missing = [day for day in days if day not in known]
        for day, windows in zip(missing, pool.imap(read_day, missing), strict=True):
            if not is_complete(windows):
                log.warning("%s is skipped: the source is incomplete", day)
                continue
            for region, store in stores.items():
                for window in windows[region]:
                    store.save(window)


if __name__ == "__main__":
    setup_logging()
    if len(sys.argv) != 3:
        sys.exit("Usage: python -m scripts.import_history FIRST_DAY LAST_DAY (example: 2026-12-01 2026-12-21)")
    main(date.fromisoformat(sys.argv[1]), date.fromisoformat(sys.argv[2]))
