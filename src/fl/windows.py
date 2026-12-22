"""Turn snapshots into traffic windows, and keep them in a file that belongs to one client."""

import json
import logging
import os
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import fmean
from typing import TextIO

log = logging.getLogger("windows")


@dataclass(frozen=True)
class Window:
    start: int  # Unix time of the beginning of the window
    traffic: float  # average number of aircraft in the air at the same moment
    snapshots: int  # how many pictures of the sky were used


class WindowBuilder:
    """Group snapshots by window.

    Traffic is the AVERAGE of the snapshots, not their sum. So asking OpenSky twice as often does
    not double the traffic, and a window with one missing snapshot is still correct.
    """

    def __init__(self, seconds: int):
        self.seconds = seconds
        self._start: int | None = None
        self._airborne: list[int] = []

    def add(self, time: int, flights: list[dict]) -> Window | None:
        """Add a snapshot. Returns the previous window when this snapshot starts a new one."""
        start = time - time % self.seconds
        finished = None
        if self._start is not None and start != self._start:
            finished = Window(self._start, fmean(self._airborne), len(self._airborne))
            self._airborne = []

        self._start = start
        self._airborne.append(sum(not flight["on_ground"] for flight in flights))
        return finished


class WindowStore:
    """The private data of one client: one JSON line per window."""

    def __init__(self, folder: Path, region: str):
        self.path = Path(folder) / region / "windows.jsonl"
        self.windows: dict[int, Window] = {}
        if self.path.exists():
            self._load()

    def _load(self) -> None:
        """A power cut can leave half a line. It is removed: its window will be read again from Kafka."""
        broken = 0
        for line in self.path.read_text(encoding="utf-8").splitlines():
            try:
                window = Window(**json.loads(line))
            except (ValueError, TypeError):
                broken += 1
                continue
            self.windows[window.start] = window
        if broken:
            log.warning("%s: %d broken lines removed", self.path, broken)
            repaired = self.path.with_suffix(".tmp")
            with repaired.open("w", encoding="utf-8") as file:
                self._write(file, "".join(self._line(w) for w in self.windows.values()))
            repaired.replace(self.path)  # in one step: there is always one complete file

    @staticmethod
    def _write(file: TextIO, text: str) -> None:
        """Wait until the text is really on the disk. Only then the client may save its position in Kafka."""
        file.write(text)
        file.flush()
        os.fsync(file.fileno())

    @staticmethod
    def _line(window: Window) -> str:
        return json.dumps(asdict(window)) + "\n"

    def save(self, window: Window) -> bool:
        """False if this window is already stored, for example after a restart."""
        if window.start in self.windows:
            return False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as file:
            self._write(file, self._line(window))
        self.windows[window.start] = window
        return True
