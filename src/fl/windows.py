"""Turn snapshots into traffic windows, and keep them in a file that belongs to one client."""

import json
from dataclasses import asdict, dataclass
from pathlib import Path
from statistics import fmean


@dataclass(frozen=True)
class Window:
    start: int  # Unix time of the beginning of the window
    traffic: float  # average number of aircraft in the air at the same moment
    on_ground_share: float  # between 0 and 1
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
        self._ground_share: list[float] = []

    def add(self, time: int, flights: list[dict]) -> Window | None:
        """Add a snapshot. Returns the previous window when this snapshot starts a new one."""
        start = time - time % self.seconds
        finished = None
        if self._start is not None and start != self._start:
            finished = Window(
                self._start,
                fmean(self._airborne),
                fmean(self._ground_share),
                len(self._airborne),
            )
            self._airborne, self._ground_share = [], []

        self._start = start
        on_ground = sum(flight["on_ground"] for flight in flights)
        self._airborne.append(len(flights) - on_ground)
        self._ground_share.append(on_ground / len(flights) if flights else 0.0)
        return finished


class WindowStore:
    """The private data of one client: one JSON line per window."""

    def __init__(self, folder: Path, region: str):
        self.path = Path(folder) / region / "windows.jsonl"
        self.windows: dict[int, Window] = {}
        if self.path.exists():
            for line in self.path.read_text(encoding="utf-8").splitlines():
                window = Window(**json.loads(line))
                self.windows[window.start] = window

    def save(self, window: Window) -> bool:
        """False if this window is already stored, for example after a restart."""
        if window.start in self.windows:
            return False
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("a", encoding="utf-8") as file:
            file.write(json.dumps(asdict(window)) + "\n")
        self.windows[window.start] = window
        return True
