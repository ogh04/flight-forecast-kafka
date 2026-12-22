"""Build traffic windows from past days, so that we do not have to wait for weeks of live data.

python -m scripts.import_history 2026-11-01 2026-12-21

Source: the daily history of adsb.lol (Open Database License, https://www.adsb.lol/docs/open-data/historical/).
One day is about 3.5 GB. It is read during the download and never stored: we keep only the counts.

The result is one small file, datasets/adsb_lol.csv. It is never mixed with the live data, because
adsb.lol and OpenSky do not have the same antennas, so they do not see the same number of aircraft.
"""

import gzip
import io
import logging
import re
import sys
import tarfile
import time
from datetime import UTC, date, datetime, timedelta
from multiprocessing import Pool

import numpy as np
import requests

from src.common.areas import STUDY_REGIONS, region_of
from src.common.kafka_io import setup_logging
from src.consumers.filter_consumer import MAX_POSITION_AGE
from src.fl.evaluation.dataset import COLUMNS, DATASET, REFUSED_DAYS, add_rows, read_dataset

log = logging.getLogger("history")

URL = "https://github.com/adsblol/globe_history_{day:%Y}/releases/download/{tag}/{tag}.tar.{part}"
TAG = "v{day:%Y.%m.%d}-planes-readsb-prod-0"
DAY = 86_400
WINDOW = 600
SNAPSHOT_EVERY = 120  # seconds, close to the live producer
# The first picture is at 00:01, because the positions of the day before are in another file.
SNAPSHOTS = np.arange(60, DAY, SNAPSHOT_EVERY)
ATTEMPTS = 3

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


def last_positions(content: bytes, day_start: int) -> tuple[np.ndarray, list[tuple[float, float]]]:
    """The snapshots where this aircraft was in the air, and its position in each of them.

    A position is used for 60 seconds, like in the live filter.
    """
    positions = POSITION.findall(content)
    if not positions:
        return np.empty(0, dtype=int), []
    offset = float(START.search(content).group(1)) - day_start
    times = np.array([float(p[0]) for p in positions]) + offset
    last = np.searchsorted(times, SNAPSHOTS, side="right") - 1
    recent = np.flatnonzero((last >= 0) & (SNAPSHOTS - times[last] <= MAX_POSITION_AGE))
    flying = np.array([i for i in recent if positions[last[i]][3] != b'"ground"'], dtype=int)
    return flying, [(float(positions[last[i]][1]), float(positions[last[i]][2])) for i in flying]


def read_aircraft(day: date):
    """The content of each aircraft file of one day."""
    with tarfile.open(fileobj=io.BufferedReader(Download(day), 1 << 20), mode="r|") as archive:
        for file in archive:
            # A name with "~" is not a real aircraft id, and OpenSky does not have these.
            if "trace_full_" in file.name and "~" not in file.name:
                yield gzip.decompress(archive.extractfile(file).read())


def count_day(day: date) -> dict[str, np.ndarray]:
    """Average number of aircraft in the air for each window: per region, and in the whole world."""
    day_start = midnight(day)
    counts = {name: np.zeros(len(SNAPSHOTS)) for name in COLUMNS}
    for content in read_aircraft(day):
        snapshots, places = last_positions(content, day_start)
        counts["world"][snapshots] += 1
        for snapshot, (latitude, longitude) in zip(snapshots, places, strict=True):
            region = region_of(latitude, longitude, STUDY_REGIONS)
            if region:
                counts[region][snapshot] += 1
    per_window = WINDOW // SNAPSHOT_EVERY
    return {name: values.reshape(-1, per_window).mean(axis=1) for name, values in counts.items()}


def read_day(day: date) -> dict[str, np.ndarray]:
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return count_day(day)
        except (requests.RequestException, OSError, tarfile.TarError) as error:
            log.warning("%s, attempt %d: %s", day, attempt, error)
            time.sleep(10 * attempt)
    raise RuntimeError(f"{day} could not be downloaded")


def midnight(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())


def is_complete(world: np.ndarray) -> bool:
    """False if the world loses half of its aircraft in 10 minutes: the antennas failed, not the airlines."""
    return bool(np.all(world[1:] >= world[:-1] / 2))


def main(first: date, last: date) -> None:
    known = read_dataset() if DATASET.exists() else {}
    days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
    missing = [day for day in days if midnight(day) not in known.get("morocco", {})]
    with Pool(2) as pool:
        for day, counts in zip(missing, pool.imap(read_day, missing), strict=True):
            if is_complete(counts["world"]):
                add_rows(midnight(day), counts)
                log.info("%s: saved", day)
            else:
                add_rows(midnight(day), counts, REFUSED_DAYS)
                log.warning("%s is refused: the source is incomplete", day)


if __name__ == "__main__":
    setup_logging()
    if len(sys.argv) != 3:
        sys.exit("Usage: python -m scripts.import_history FIRST_DAY LAST_DAY (example: 2026-11-01 2026-12-21)")
    main(date.fromisoformat(sys.argv[1]), date.fromisoformat(sys.argv[2]))
