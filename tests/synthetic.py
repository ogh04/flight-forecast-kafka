"""Invented traffic, used ONLY in the tests. It never enters Kafka or the real results."""

import math
import random

from src.fl.windows import Window

LOCAL_HOUR = {"europe": 1, "america": -6, "africa_middle_east": 3}  # hours after UTC
LEVEL = {"europe": 3000, "america": 5000, "africa_middle_east": 700}


def daily_cycle(region: str, days: int, noise: float = 0.05, seed: int = 0) -> dict[int, Window]:
    """More flights in the day than in the night, with some noise."""
    rng = random.Random(f"{region}-{seed}")
    windows = {}
    for start in range(0, days * 86_400, 600):
        hour = start / 3600 + LOCAL_HOUR[region]
        cycle = 1 + 0.5 * math.cos(2 * math.pi * (hour - 14) / 24)  # maximum at 14:00 local time
        traffic = LEVEL[region] * cycle * rng.gauss(1, noise)
        windows[start] = Window(start, traffic, 6)
    return windows


def constant(region: str, days: int) -> dict[int, Window]:
    return {s: Window(s, LEVEL[region], 6) for s in range(0, days * 86_400, 600)}
