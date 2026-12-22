"""The model: inputs, training and federated averaging. No Kafka here.

Question: how many aircraft will be in the air in this region one hour later?

The model does not predict the number directly, but the CHANGE in per cent. A change of +10% means
the same thing over Morocco (30 aircraft) and over America (5,000), so the regions can learn together.
"""

from dataclasses import dataclass

import numpy as np

from src.fl.windows import Window

MODEL_VERSION = "traffic-v3"  # updates from another version are refused
FEATURES = [
    "usual_change",  # what usually happens in the next hour, average of the last 7 days
    "change_yesterday",
    "change_last_week",  # same day of the week
    "level",  # is there more traffic than usual now?
    "level_yesterday",
    "level_last_week",
    "trend",  # did it grow faster than usual in the last 30 minutes?
    "noise",  # is this window different from the two before it?
]
WEEK = 7
TREND_WINDOWS = 3

# The prices for going far from the received model (see `train`). Chosen on November 2026 only.
ROUND_PULL = 30.0
ADAPT_PULL = 100.0
ALONE_PULL = 10.0


@dataclass(frozen=True)
class Samples:
    """One line per moment: what we knew then, and what happened one hour later."""

    start: np.ndarray
    X: np.ndarray
    now: np.ndarray
    later: np.ndarray  # NaN when the future is not known yet

    def __len__(self) -> int:
        return len(self.start)

    def where(self, mask: np.ndarray) -> "Samples":
        return Samples(self.start[mask], self.X[mask], self.now[mask], self.later[mask])

    def known(self) -> "Samples":
        return self.where(~np.isnan(self.later))

    @property
    def y(self) -> np.ndarray:
        """The real change, as a logarithm: 0 = no change, 0.1 = about +10%."""
        return np.log1p(self.later) - np.log1p(self.now)


def shift(values: np.ndarray, windows: int) -> np.ndarray:
    """The value `windows` later (or earlier if negative). NaN outside the known period."""
    moved = np.full(len(values), np.nan)
    if windows > 0:
        moved[:-windows] = values[windows:]
    elif windows < 0:
        moved[-windows:] = values[:windows]
    else:
        moved[:] = values
    return moved


def average(columns: list[np.ndarray]) -> np.ndarray:
    """Average of the known values only. NaN if none is known."""
    table = np.array(columns)
    count = (~np.isnan(table)).sum(axis=0)
    return np.divide(np.nansum(table, axis=0), count, out=np.full(table.shape[1], np.nan), where=count > 0)


def make_samples(windows: dict[int, Window], seconds: int, horizon: int, memory: int = WEEK) -> Samples:
    """Every moment with enough history: the last 30 minutes and at least one of the past days.

    `memory` = how many past days we may look at. A region that starts has a memory of one day.

    A missing window stays unknown (NaN). It is never replaced by zero.
    """
    if not windows:
        empty = np.empty(0)
        return Samples(empty, np.empty((0, len(FEATURES))), empty, empty)
    first, last = min(windows), max(windows)
    start = np.arange(first, last + seconds, seconds)
    traffic = np.array([windows[s].traffic if s in windows else np.nan for s in start.tolist()])
    log = np.log1p(traffic)
    # The past days are smoothed over 30 minutes. The present is not: we do not know the next window.
    smooth = average([shift(log, -1), log, shift(log, 1)])

    day = 86_400 // seconds
    past = [-day * d for d in range(1, memory + 1)]
    changes = [shift(smooth, p + horizon) - shift(smooth, p) for p in past]
    levels = [log - shift(smooth, p) for p in past]
    trends = [shift(smooth, p) - shift(smooth, p - TREND_WINDOWS) for p in past]
    usual_change, usual_level = average(changes), average(levels)

    unknown = np.full(len(log), np.nan)
    last_week = changes[WEEK - 1] if memory >= WEEK else unknown
    level_last_week = levels[WEEK - 1] if memory >= WEEK else unknown

    X = np.column_stack(
        [
            usual_change,
            np.where(np.isnan(changes[0]), usual_change, changes[0]),
            np.where(np.isnan(last_week), usual_change, last_week),  # no data 7 days ago: the usual
            usual_level,
            np.where(np.isnan(levels[0]), usual_level, levels[0]),
            np.where(np.isnan(level_last_week), usual_level, level_last_week),
            log - shift(log, -TREND_WINDOWS) - average(trends),
            log - average([log, shift(log, -1), shift(log, -2)]),
        ]
    )
    samples = Samples(start, X, traffic, shift(traffic, horizon))
    return samples.where(~np.isnan(X).any(axis=1))


def new_model() -> tuple[np.ndarray, float]:
    """All zeros: "nothing will change"."""
    return np.zeros(len(FEATURES)), 0.0


def train(samples: Samples, weights: np.ndarray, bias: float, pull: float) -> tuple[np.ndarray, float]:
    """Linear regression that pays a price for going far from the weights it received.

    `pull` is this price. The same function does the three jobs of the project:
    - one federated round (start from the shared model),
    - a region that learns alone (start from zero),
    - the adaptation of the shared model to one region.
    """
    X = np.column_stack([samples.X, np.ones(len(samples))])
    received = np.append(weights, bias)
    left = X.T @ X + pull * np.eye(len(received))
    solution = np.linalg.solve(left, X.T @ samples.y + pull * received)
    return solution[:-1], float(solution[-1])


def predict(samples: Samples, weights: np.ndarray, bias: float) -> np.ndarray:
    """The number of aircraft one hour later."""
    return np.maximum(np.expm1(np.log1p(samples.now) + samples.X @ weights + bias), 0)


def federated_average(updates: list[dict]) -> tuple[np.ndarray, float]:
    """FedAvg: the average of the models. A client with more samples counts more."""
    samples = np.array([u["samples"] for u in updates], dtype=float)
    share = samples / samples.sum()
    weights = share @ np.array([u["weights"] for u in updates], dtype=float)
    return weights, float(share @ np.array([u["bias"] for u in updates], dtype=float))


def error_percent(real: np.ndarray, predicted: np.ndarray) -> float:
    """Total error divided by total traffic: 5 = wrong by 5 aircraft for every 100."""
    return float(100 * np.abs(real - predicted).sum() / real.sum())
