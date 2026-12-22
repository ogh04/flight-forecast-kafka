"""The dataset of the study: one line per 10 minutes, one column for the world and one per region."""

import csv
from pathlib import Path

import numpy as np

from src.common.areas import STUDY_REGIONS
from src.fl.windows import Window

DATASET = Path("datasets/adsb_lol.csv")
REFUSED_DAYS = Path("datasets/refused_days.csv")  # days where the source was incomplete
COLUMNS = ("world", *STUDY_REGIONS)
SNAPSHOTS_PER_WINDOW = 5


def read_dataset(path: Path = DATASET, columns: tuple[str, ...] = tuple(STUDY_REGIONS)) -> dict[str, dict[int, Window]]:
    """region -> start of the window -> window"""
    result = {name: {} for name in columns}
    with path.open(encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            start = int(row["time"])
            for region, windows in result.items():
                windows[start] = Window(start, float(row[region]), SNAPSHOTS_PER_WINDOW)
    return result


def add_rows(first: int, counts: dict[str, np.ndarray], path: Path = DATASET, seconds: int = 600) -> None:
    """Add the windows of one day at the end of the file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with path.open("a", encoding="utf-8", newline="") as file:
        writer = csv.writer(file, lineterminator="\n")
        if new:
            writer.writerow(["time", *COLUMNS])
        for i in range(len(next(iter(counts.values())))):
            writer.writerow([first + i * seconds, *(f"{counts[name][i]:.1f}" for name in COLUMNS)])
